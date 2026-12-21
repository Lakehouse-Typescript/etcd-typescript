import { createHash } from "node:crypto";

function digestId(data: Buffer | string): string {
  return createHash("sha1").update(data).digest().readBigUInt64BE(0).toString();
}

// etcd hashes the sorted peer URLs, the cluster name, and (for additions) Unix seconds.
export function memberId(peerUrls: readonly string[], token = "", seconds?: number): string {
  return digestId([...peerUrls].sort().join("") + token + (seconds === undefined ? "" : String(seconds)));
}

export function clusterId(memberIds: readonly string[]): string {
  const ids = memberIds.map(BigInt).sort((a, b) => a < b ? -1 : a > b ? 1 : 0);
  const bytes = Buffer.alloc(ids.length * 8);
  ids.forEach((id, i) => bytes.writeBigUInt64BE(id, i * 8));
  return digestId(bytes);
}
