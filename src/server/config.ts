import { EtcdServerError } from "../core/errors.js";
import { clusterId, memberId } from "../raft/identity.js";
import { peerOrigin, peerUrl } from "../raft/peer.js";
import { unixAddress } from "../protocol/address.js";
import type { Member, NodeIdentity } from "../raft/types.js";

/** How a member finds its cluster. */
export interface ClusterOptions {
  /** The name of this member in `initialCluster`. Default: `default`. */
  name?: string | undefined;
  /** One address for other members. `listenPeerUrls` takes several. */
  listenPeerUrl?: string | undefined;
  /** Where other members connect. Default: `http://127.0.0.1:2380`. */
  listenPeerUrls?: readonly string[] | undefined;
  /** The addresses that other members use, when they differ from the ones that this member listens on. */
  initialAdvertisePeerUrls?: readonly string[] | undefined;
  /** All members of a new cluster with their peer addresses: `{ n1: "http://10.0.0.1:2380", n2: "http://10.0.0.2:2380" }`. Default: this member alone. */
  initialCluster?: Readonly<Record<string, string | readonly string[]>> | undefined;
  /** A name for the cluster that keeps separate clusters apart. Use the same one on every member. Default: `etcd-cluster`. */
  clusterToken?: string | undefined;
}

export function clientUrl(value: string): string { return listenUrl(value, "client"); }

/** Checks an address and returns its short form. `kind` names the option in the message. */
export function listenUrl(value: string, kind: "client" | "gateway" | "metrics"): string {
  if (unixAddress(value)) return value;
  const url = URL.canParse(value) ? new URL(value) : undefined;
  if (!url || !["http:", "https:"].includes(url.protocol) || !url.hostname || url.username || url.password ||
    url.pathname !== "/" || url.search || url.hash) throw new EtcdServerError("INVALID_OPTIONS", "Invalid " + kind + " URL: " + value);
  return url.origin;
}

export function identityFor(options: ClusterOptions): NodeIdentity {
  const name = options.name ?? "default";
  const token = options.clusterToken ?? "etcd-cluster";
  const initial = options.initialCluster ?? { [name]: options.initialAdvertisePeerUrls ?? options.listenPeerUrls ?? options.listenPeerUrl ?? "http://127.0.0.1:2380" };
  if (!Object.hasOwn(initial, name)) throw new EtcdServerError("INVALID_OPTIONS", "The initial cluster must include this member");
  if (options.initialAdvertisePeerUrls && options.initialCluster) {
    const configured = initial[name]!;
    const urls = (typeof configured === "string" ? [configured] : [...configured]).map((url) => peerOrigin(peerUrl(url))).sort();
    const advertised = options.initialAdvertisePeerUrls.map((url) => peerOrigin(peerUrl(url))).sort();
    if (!advertised.length || advertised.join("\n") !== urls.join("\n")) {
      throw new EtcdServerError("INVALID_OPTIONS", "Initial advertise peer URLs must match the local member in the initial cluster");
    }
  }
  const members: Member[] = Object.entries(initial).map(([memberName, value]) => {
    const urls = (typeof value === "string" ? [value] : [...value]).map((u) => peerOrigin(peerUrl(u)));
    if (!memberName || !urls.length) throw new EtcdServerError("INVALID_OPTIONS", "Each member needs a name and a peer URL");
    return { id: memberId(urls, token), name: memberName, peerUrls: urls, clientUrls: [], learner: false };
  }).sort((a, b) => BigInt(a.id) < BigInt(b.id) ? -1 : 1);
  const cluster = clusterId(members.map((m) => m.id));
  const self = members.find((m) => m.name === name)!;
  return { clusterId: cluster, memberId: self.id, genesis: { members } };
}
