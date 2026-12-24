import type { Int64Text, KeyValue } from "../core/messages.js";
import { WireReader, bytesFieldSize, varintSize, writeBytesField, writeVarint } from "./wire.js";

// mvccpb.KeyValue has the fields key = 1, create_revision = 2, mod_revision = 3, version = 4, value = 5 and lease = 6.
const EMPTY = Buffer.alloc(0);

function integer(text: string): number | bigint {
  const value = Number(text);
  return value >= 0 && value <= Number.MAX_SAFE_INTEGER ? value : BigInt(text);
}

export function keyValueSize(kv: KeyValue): number {
  let size = 0;
  if (kv.key.length) size += bytesFieldSize(1, kv.key.length);
  if (kv.create_revision !== "0") size += 1 + varintSize(integer(kv.create_revision));
  if (kv.mod_revision !== "0") size += 1 + varintSize(integer(kv.mod_revision));
  if (kv.version !== "0") size += 1 + varintSize(integer(kv.version));
  if (kv.value.length) size += bytesFieldSize(5, kv.value.length);
  if (kv.lease !== "0") size += 1 + varintSize(integer(kv.lease));
  return size;
}

export function writeKeyValue(output: Uint8Array, offset: number, kv: KeyValue): number {
  if (kv.key.length) offset = writeBytesField(output, offset, 1, kv.key);
  if (kv.create_revision !== "0") { output[offset++] = 16; offset = writeVarint(output, offset, integer(kv.create_revision)); }
  if (kv.mod_revision !== "0") { output[offset++] = 24; offset = writeVarint(output, offset, integer(kv.mod_revision)); }
  if (kv.version !== "0") { output[offset++] = 32; offset = writeVarint(output, offset, integer(kv.version)); }
  if (kv.value.length) offset = writeBytesField(output, offset, 5, kv.value);
  if (kv.lease !== "0") { output[offset++] = 48; offset = writeVarint(output, offset, integer(kv.lease)); }
  return offset;
}

export function encodeKeyValue(kv: KeyValue): Buffer {
  const output = Buffer.allocUnsafe(keyValueSize(kv));
  writeKeyValue(output, 0, kv);
  return output;
}

/** A tombstone in the backend has only the key. */
export function encodeTombstone(key: Uint8Array): Buffer {
  const output = Buffer.allocUnsafe(bytesFieldSize(1, key.length));
  writeBytesField(output, 0, 1, key);
  return output;
}

export function decodeKeyValue(data: Buffer): KeyValue {
  const reader = new WireReader(data);
  let key: Buffer = EMPTY, value: Buffer = EMPTY;
  let create: Int64Text = "0", mod: Int64Text = "0", version: Int64Text = "0", lease: Int64Text = "0";
  while (reader.next()) {
    switch (reader.field) {
      case 1: key = reader.bytesValue(); break;
      case 2: create = reader.integer().int64(); break;
      case 3: mod = reader.integer().int64(); break;
      case 4: version = reader.integer().int64(); break;
      case 5: value = reader.bytesValue(); break;
      case 6: lease = reader.integer().int64(); break;
      default: reader.skip();
    }
  }
  return { key, value, create_revision: create, mod_revision: mod, version, lease };
}

/** The key of a revision in the backend. */
export function revisionKey(main: number, sub = 0, deleted = false): Buffer {
  const bytes = Buffer.allocUnsafe(deleted ? 18 : 17);
  bytes.writeUInt32BE(Math.floor(main / 0x100000000), 0);
  bytes.writeUInt32BE(main % 0x100000000, 4);
  bytes[8] = 0x5f;
  bytes.writeUInt32BE(Math.floor(sub / 0x100000000), 9);
  bytes.writeUInt32BE(sub % 0x100000000, 13);
  if (deleted) bytes[17] = 0x74;
  return bytes;
}
