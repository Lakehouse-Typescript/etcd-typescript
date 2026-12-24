export type WireValue = bigint | Buffer;

const EMPTY = Buffer.alloc(0);

/** The number of bytes of a protobuf varint. Negative values take ten bytes. */
export function varintSize(value: number | bigint): number {
  if (typeof value === "bigint") {
    if (value < 0n) return 10;
    if (value > 0x1fffffffffffffn) { let size = 1; for (let n = value >> 7n; n; n >>= 7n) size++; return size; }
    value = Number(value);
  }
  if (value < 0) return 10;
  let size = 1;
  while (value >= 128) { value = Math.floor(value / 128); size++; }
  return size;
}

/** Writes a varint and returns the position after it. */
export function writeVarint(output: Uint8Array, offset: number, value: number | bigint): number {
  if (typeof value === "bigint") {
    if (value < 0n || value > 0x1fffffffffffffn) {
      let n = BigInt.asUintN(64, value);
      while (n >= 128n) { output[offset++] = Number(n & 127n) | 128; n >>= 7n; }
      output[offset++] = Number(n);
      return offset;
    }
    value = Number(value);
  } else if (value < 0) return writeVarint(output, offset, BigInt(value));
  while (value > 0x7fffffff) { output[offset++] = value % 128 | 128; value = Math.floor(value / 128); }
  while (value >= 128) { output[offset++] = value & 127 | 128; value >>>= 7; }
  output[offset++] = value;
  return offset;
}

function checkField(field: number): void {
  if (!Number.isInteger(field) || field < 1 || field > 0x1fffffff) throw new Error("Invalid protobuf field");
}

export function encodeVarints(fields: ReadonlyArray<readonly [number, bigint | number]>): Buffer {
  let size = 0;
  for (const [field, value] of fields) {
    checkField(field);
    if (value) size += varintSize(field * 8) + varintSize(value);
  }
  const output = Buffer.allocUnsafe(size);
  let offset = 0;
  for (const [field, value] of fields) if (value) offset = writeVarint(output, writeVarint(output, offset, field * 8), value);
  return output;
}

export function bytesFieldSize(field: number, length: number): number {
  return varintSize(field * 8) + varintSize(length) + length;
}

/** `length` is the size of the whole field when the caller writes more bytes after `value`. */
export function writeBytesField(output: Uint8Array, offset: number, field: number, value: Uint8Array, length = value.length): number {
  offset = writeVarint(output, writeVarint(output, offset, field * 8 + 2), length);
  output.set(value, offset);
  return offset + value.length;
}

export function encodeBytes(field: number, value: Uint8Array): Buffer {
  checkField(field);
  const output = Buffer.allocUnsafe(bytesFieldSize(field, value.length));
  writeBytesField(output, 0, field, value);
  return output;
}

export function wireNumber(fields: ReadonlyMap<number, WireValue[]>, field: number): bigint {
  const value = fields.get(field)?.at(-1) ?? 0n;
  if (typeof value !== "bigint") throw new Error("Invalid protobuf integer");
  return value;
}

export function wireBytes(fields: ReadonlyMap<number, WireValue[]>, field: number): Buffer {
  const value = fields.get(field)?.at(-1) ?? EMPTY;
  if (!Buffer.isBuffer(value)) throw new Error("Invalid protobuf bytes");
  return value;
}

/** Reads protobuf fields one by one. Byte fields are views of the input. */
export class WireReader {
  offset: number;
  /** The field that `next()` found, and its wire type. */
  field = 0;
  type = 0;

  constructor(private readonly bytes: Buffer, start = 0, private readonly end = bytes.length) { this.offset = start; }

  next(): boolean {
    if (this.offset >= this.end) return false;
    const first = this.bytes[this.offset]!;
    let tag = first;
    if (first < 128) this.offset++; else tag = this.number();
    this.type = tag % 8;
    this.field = Math.floor(tag / 8);
    if (this.field < 1 || this.field > 0x1fffffff) throw new Error("Invalid protobuf field");
    return true;
  }

  /** An integer that has to be small enough for a JavaScript number. */
  number(): number {
    let value = 0, scale = 1;
    const start = this.offset;
    while (this.offset < this.end) {
      const byte = this.bytes[this.offset++]!;
      value += (byte & 127) * scale;
      if (byte < 128) {
        if (value > Number.MAX_SAFE_INTEGER) break;
        return value;
      }
      scale *= 128;
      if (this.offset - start === 8) break;
    }
    this.offset = start;
    const exact = this.bigint();
    if (exact > 0x1fffffffffffffn) throw new Error("Protobuf integer exceeds the supported range");
    return Number(exact);
  }

  /** An unsigned integer of up to 64 bits. */
  bigint(): bigint {
    let low = 0, high = 0;
    for (let i = 0; i < 10 && this.offset < this.end; i++) {
      const byte = this.bytes[this.offset++]!;
      if (i === 9 && byte > 1) break;
      if (i < 4) low += (byte & 127) * 2 ** (7 * i);
      else high += (byte & 127) * 2 ** (7 * (i - 4));
      if (byte < 128) return i < 7 ? BigInt(low + high * 0x10000000) : BigInt(low) + BigInt(high) * 0x10000000n;
    }
    throw new Error("Invalid protobuf varint");
  }

  /** A signed 64-bit integer as decimal text. */
  int64(): `${bigint}` {
    const small = this.small();
    return small >= 0 ? `${small}` as `${bigint}` : `${BigInt.asIntN(64, this.bigint())}`;
  }

  /** An unsigned 64-bit integer as decimal text. */
  uint64(): `${bigint}` {
    const small = this.small();
    return small >= 0 ? `${small}` as `${bigint}` : `${this.bigint()}`;
  }

  /** Reads an integer of up to seven bytes. For others it returns -1 and stays at the same place. */
  private small(): number {
    let value = 0, scale = 1;
    const last = Math.min(this.end, this.offset + 7);
    for (let i = this.offset; i < last; i++) {
      const byte = this.bytes[i]!;
      value += (byte & 127) * scale;
      if (byte < 128) { this.offset = i + 1; return value; }
      scale *= 128;
    }
    return -1;
  }

  get more(): boolean { return this.offset < this.end; }

  /** A reader for the contents of the field that `next()` found. */
  message(): WireReader {
    const length = this.type === 2 ? this.number() : -1;
    if (length < 0 || length > this.end - this.offset) throw new Error("Invalid protobuf length");
    const start = this.offset;
    this.offset += length;
    return new WireReader(this.bytes, start, this.offset);
  }

  bytesValue(): Buffer {
    const length = this.type === 2 ? this.number() : -1;
    if (length < 0 || length > this.end - this.offset) throw new Error("Invalid protobuf length");
    const start = this.offset;
    this.offset += length;
    return this.bytes.subarray(start, this.offset);
  }

  /** Requires an integer field. */
  integer(): this {
    if (this.type !== 0) throw new Error("Invalid protobuf integer");
    return this;
  }

  skip(): void {
    if (this.type === 0) { this.bigint(); return; }
    if (this.type === 2) { this.bytesValue(); return; }
    const size = this.type === 1 ? 8 : this.type === 5 ? 4 : -1;
    if (size < 0 || size > this.end - this.offset) throw new Error("Invalid protobuf length");
    this.offset += size;
  }
}

export function readFields(bytes: Buffer): Map<number, WireValue[]> {
  const fields = new Map<number, WireValue[]>(), reader = new WireReader(bytes);
  while (reader.next()) {
    const { field, type, offset } = reader;
    let value: WireValue;
    if (type === 0) value = reader.bigint();
    else if (type === 2) value = reader.bytesValue();
    else { reader.skip(); value = bytes.subarray(offset, reader.offset); }
    const values = fields.get(field);
    if (values) values.push(value); else fields.set(field, [value]);
  }
  return fields;
}
