export type WireValue = bigint | Buffer;

export function encodeVarints(fields: ReadonlyArray<readonly [number, bigint]>): Buffer {
  const bytes: number[] = [];
  const write = (value: bigint): void => {
    let n = BigInt.asUintN(64, value);
    while (n >= 128n) { bytes.push(Number(n & 127n) | 128); n >>= 7n; }
    bytes.push(Number(n));
  };
  for (const [field, value] of fields) {
    if (!Number.isInteger(field) || field < 1 || field > 0x1fffffff) throw new Error("Invalid protobuf field");
    if (value !== 0n) { write(BigInt(field) << 3n); write(value); }
  }
  return Buffer.from(bytes);
}

export function encodeBytes(field: number, value: Uint8Array): Buffer {
  if (!Number.isInteger(field) || field < 1 || field > 0x1fffffff) throw new Error("Invalid protobuf field");
  const varint = (input: number): Buffer => {
    const bytes: number[] = [];
    let n = input;
    while (n >= 128) { bytes.push((n & 127) | 128); n = Math.floor(n / 128); }
    bytes.push(n);
    return Buffer.from(bytes);
  };
  return Buffer.concat([varint(field * 8 + 2), varint(value.length), value]);
}

export function wireNumber(fields: ReadonlyMap<number, WireValue[]>, field: number): bigint {
  const value = fields.get(field)?.at(-1) ?? 0n;
  if (typeof value !== "bigint") throw new Error("Invalid protobuf integer");
  return value;
}

export function wireBytes(fields: ReadonlyMap<number, WireValue[]>, field: number): Buffer {
  const value = fields.get(field)?.at(-1) ?? Buffer.alloc(0);
  if (!Buffer.isBuffer(value)) throw new Error("Invalid protobuf bytes");
  return value;
}

export function readFields(bytes: Buffer): Map<number, WireValue[]> {
  let offset = 0;
  const varint = (): bigint => {
    let value = 0n;
    for (let shift = 0n; shift < 70n && offset < bytes.length; shift += 7n) {
      const byte = bytes[offset++]!;
      if (shift === 63n && byte > 1) break;
      value |= BigInt(byte & 127) << shift;
      if (!(byte & 128)) return value;
    }
    throw new Error("Invalid protobuf varint");
  };
  const fields = new Map<number, WireValue[]>();
  while (offset < bytes.length) {
    const tag = varint(), field = Number(tag >> 3n), type = Number(tag & 7n);
    if (field < 1 || field > 0x1fffffff) throw new Error("Invalid protobuf field");
    let value: WireValue;
    if (type === 0) value = varint();
    else {
      const size = type === 1 ? 8 : type === 5 ? 4 : type === 2 ? Number(varint()) : -1;
      if (!Number.isSafeInteger(size) || size < 0 || size > bytes.length - offset) throw new Error("Invalid protobuf length");
      value = Buffer.from(bytes.subarray(offset, offset + size));
      offset += size;
    }
    const values = fields.get(field) ?? [];
    values.push(value);
    fields.set(field, values);
  }
  return fields;
}
