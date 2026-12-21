import { clusterId, memberId } from "../raft/identity.js";
import { peerOrigin, peerUrl } from "../raft/peer.js";
import { unixAddress } from "../protocol/address.js";
import type { Member, NodeIdentity } from "../raft/types.js";

export interface ClusterOptions {
  name?: string;
  listenPeerUrl?: string;
  listenPeerUrls?: readonly string[];
  initialAdvertisePeerUrls?: readonly string[];
  initialCluster?: Readonly<Record<string, string | readonly string[]>>;
  clusterToken?: string;
}

export function clientUrl(value: string): string {
  if (unixAddress(value)) return value;
  const url = new URL(value);
  if (!["http:", "https:"].includes(url.protocol) || !url.hostname || url.username || url.password ||
    url.pathname !== "/" || url.search || url.hash) throw new Error("Invalid client URL: " + value);
  return url.origin;
}

export function identityFor(options: ClusterOptions): NodeIdentity {
  const name = options.name ?? "default";
  const token = options.clusterToken ?? "etcd-cluster";
  const initial = options.initialCluster ?? { [name]: options.initialAdvertisePeerUrls ?? options.listenPeerUrls ?? options.listenPeerUrl ?? "http://127.0.0.1:2380" };
  if (!Object.hasOwn(initial, name)) throw new Error("The initial cluster must include this member");
  if (options.initialAdvertisePeerUrls && options.initialCluster) {
    const configured = initial[name]!;
    const urls = (typeof configured === "string" ? [configured] : [...configured]).map((url) => peerOrigin(peerUrl(url))).sort();
    const advertised = options.initialAdvertisePeerUrls.map((url) => peerOrigin(peerUrl(url))).sort();
    if (!advertised.length || advertised.join("\n") !== urls.join("\n")) {
      throw new Error("Initial advertise peer URLs must match the local member in the initial cluster");
    }
  }
  const members: Member[] = Object.entries(initial).map(([memberName, value]) => {
    const urls = (typeof value === "string" ? [value] : [...value]).map((u) => peerOrigin(peerUrl(u)));
    if (!memberName || !urls.length) throw new Error("Each member needs a name and a peer URL");
    return { id: memberId(urls, token), name: memberName, peerUrls: urls, clientUrls: [], learner: false };
  }).sort((a, b) => BigInt(a.id) < BigInt(b.id) ? -1 : 1);
  const cluster = clusterId(members.map((m) => m.id));
  const self = members.find((m) => m.name === name)!;
  return { clusterId: cluster, memberId: self.id, genesis: { members } };
}
