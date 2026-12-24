import { join } from "node:path";
import { peerOrigin, peerRequest, peerRequestTls, peerSecure, peerUrl } from "../raft/peer.js";
import type { Member, NodeIdentity } from "../raft/types.js";
import { storedWalIdentity } from "../storage/wal.js";
import { identityFor } from "./config.js";
import type { ServerOptions } from "./index.js";
import { EtcdServerError } from "../core/errors.js";

interface PeerMember { id: string; name?: string; peerURLs: string[]; clientURLs?: string[]; isLearner?: boolean }

async function members(address: string, options: ServerOptions): Promise<{ clusterId: string; members: Member[] }> {
  const url = peerUrl(address);
  if (peerSecure(url) && !options.peerTls) throw new EtcdServerError("INVALID_OPTIONS", "Peer TLS credentials are required");
  return new Promise((resolve, reject) => {
    const request = peerRequest(url, {
      ...peerRequestTls(options.peerTls, options.peerClientTls), method: "GET", path: "/members",
    }, (response) => {
      const chunks: Buffer[] = [];
      let size = 0;
      response.on("data", (chunk: Buffer) => {
        size += chunk.length;
        if (size > 4 * 1024 * 1024) { request.destroy(new Error("Member list is too large")); return; }
        chunks.push(chunk);
      });
      response.once("error", reject);
      response.once("end", () => {
        try {
          const header = response.headers["x-etcd-cluster-id"];
          if (response.statusCode !== 200 || typeof header !== "string" || !/^[0-9a-f]{1,16}$/.test(header)) throw new Error("Invalid cluster response");
          const raw = JSON.parse(Buffer.concat(chunks).toString().replace(/("id"\s*:\s*)(\d+)/g, '$1"$2"')) as PeerMember[];
          if (!Array.isArray(raw) || !raw.length) throw new Error("Empty cluster membership");
          const list = raw.map((member): Member => {
            if (!/^\d+$/.test(member.id) || !member.peerURLs?.length) throw new Error("Invalid cluster member");
            return { id: member.id, name: member.name ?? "", peerUrls: member.peerURLs.map((url) => peerOrigin(peerUrl(url))),
              clientUrls: member.clientURLs ?? [], learner: Boolean(member.isLearner) };
          });
          resolve({ clusterId: BigInt("0x" + header).toString(), members: list });
        } catch (error) { reject(error); }
      });
    });
    request.setTimeout(3000, () => request.destroy(new Error("Cluster discovery timed out")));
    request.once("error", reject); request.end();
  });
}

export async function discoverIdentity(options: ServerOptions): Promise<NodeIdentity> {
  const name = options.name ?? "default", initial = options.initialCluster;
  const stored = storedWalIdentity(options.walDir || join(options.dataDir, "member", "wal"));
  if (stored) {
    const fallback = identityFor(options);
    const self = fallback.genesis.members.find((member) => member.name === name);
    if (self) self.id = stored.memberId;
    return { ...fallback, ...stored };
  }
  if (!initial || !Object.hasOwn(initial, name)) throw new EtcdServerError("INVALID_OPTIONS", "Joining requires the initial cluster and local member name");
  const expected = Object.entries(initial).map(([memberName, urls]) => ({ name: memberName,
    urls: (typeof urls === "string" ? [urls] : [...urls]).map((url) => peerOrigin(peerUrl(url))).sort() }));
  let last: unknown;
  for (const remote of expected.filter((member) => member.name !== name).flatMap((member) => member.urls)) {
    try {
      const found = await members(remote, options);
      if (found.members.length !== expected.length) throw new Error("Cluster membership does not match the initial cluster");
      let local: Member | undefined;
      for (const item of expected) {
        const member = found.members.find((m) => [...m.peerUrls].sort().join("\n") === item.urls.join("\n"));
        if (!member || member.name && member.name !== item.name) throw new Error("Cluster member URLs do not match");
        if (item.name === name) local = member;
      }
      if (!local) throw new Error("Local member is not in the cluster");
      return { clusterId: found.clusterId, memberId: local.id, genesis: { members: found.members } };
    } catch (error) { last = error; }
  }
  throw new EtcdServerError("DISCOVERY_FAILED", "Could not discover the existing cluster" +
    (last instanceof Error ? ": " + last.message : ""), { cause: last });
}
