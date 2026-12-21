import { int64 } from "./bytes.js";
import type { MvccStore } from "./mvcc.js";
import { encodeMessage } from "../protocol/schema.js";

export function crc32c(data: Buffer, seed = 0): number {
  let crc = seed ^ 0xffffffff;
  for (const byte of data) {
    crc ^= byte;
    for (let i = 0; i < 8; i++) crc = (crc >>> 1) ^ (crc & 1 ? 0x82f63b78 : 0);
  }
  return (crc ^ 0xffffffff) >>> 0;
}

export function hashKv(store: MvccStore, requested: bigint, exactRevision = false): { hash: number; compact_revision: string; hash_revision: string } {
  const revision = requested === 0n && !exactRevision ? store.revision : requested;
  let hash = crc32c(Buffer.from("key"));
  const history = exactRevision && requested === 0n ? [] : store.history(requested);
  const latest = new Map<string, (typeof history)[number]>();
  if (store.compactRevision > 0n) {
    for (const version of history) latest.set(Buffer.from(version.kv.key).toString("base64"), version);
  }
  for (const version of history) {
    const { kv, deleted, sub } = version;
    const main = int64(kv.mod_revision);
    if (main <= store.compactRevision && (deleted || latest.get(Buffer.from(kv.key).toString("base64")) !== version)) continue;
    if (deleted && main === store.compactRevision) continue;
    const key = Buffer.alloc(deleted ? 18 : 17);
    key.writeBigUInt64BE(main, 0);
    key[8] = 0x5f;
    key.writeBigUInt64BE(BigInt(sub), 9);
    if (deleted) key[17] = 0x74;
    hash = crc32c(key, hash);
    hash = crc32c(encodeMessage("mvccpb.KeyValue", deleted ? { key: kv.key } : { ...kv }), hash);
  }
  return {
    hash, compact_revision: store.compactRevision.toString(), hash_revision: revision.toString(),
  };
}
