import type { Configuration } from "../raft/types.js";

interface Node {
  Path: string; CreatedIndex: number; ModifiedIndex: number; ExpireTime: string; Value: string; Children: Record<string, Node> | null;
}

// Raft snapshot data retains the membership tree used by etcd's v2 snapshot format.
export function membershipSnapshot(configuration: Configuration, version = "3.7.0"): Buffer {
  let index = 0;
  const node = (path: string, children: Record<string, Node> | null, value = "", at = index): Node => ({
    Path: path, CreatedIndex: at, ModifiedIndex: at, ExpireTime: "0001-01-01T00:00:00Z", Value: value, Children: children,
  });
  const members: Record<string, Node> = {};
  for (const member of configuration.members) {
    const id = BigInt(member.id).toString(16), path = "/0/members/" + id;
    const at = ++index;
    const raft = JSON.stringify({ peerURLs: member.peerUrls, ...(member.learner ? { isLearner: true } : {}) });
    const children: Record<string, Node> = { raftAttributes: node(path + "/raftAttributes", null, raft, at) };
    if (member.name || member.clientUrls.length) {
      const attrs = JSON.stringify({ ...(member.name ? { name: member.name } : {}),
        ...(member.clientUrls.length ? { clientURLs: member.clientUrls } : {}) });
      children.attributes = node(path + "/attributes", null, attrs, at);
    }
    members[id] = node(path, children, "", at);
  }
  const removed: Record<string, Node> = {};
  for (const member of configuration.removed ?? []) {
    const id = BigInt(member).toString(16);
    removed[id] = node("/0/removed_members/" + id, null, "", ++index);
  }
  const root = node("/", { "0": node("/0", { members: node("/0/members", members, "", 0),
    ...(Object.keys(removed).length ? { removed_members: node("/0/removed_members", removed, "", 0) } : {}),
    version: node("/0/version", null, version, ++index) }, "", 0),
    "1": node("/1", {}, "", 0) }, "", 0);
  return Buffer.from(JSON.stringify({ Root: root, CurrentIndex: index, CurrentVersion: 2 }));
}
