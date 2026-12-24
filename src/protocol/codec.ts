import { WireReader, varintSize, writeVarint } from "./wire.js";

/** One field of a message, with the codec of its type. */
export interface CodecField {
  name: string;
  number: number;
  type: string;
  repeated: boolean;
  /** The name of the `oneof` that the field belongs to. */
  oneof?: string | undefined;
  /** The names of an enum by their number. */
  names?: ReadonlyMap<number, string> | undefined;
  message?: (() => MessageCodec) | undefined;
}

type Encoder = (output: Output, value: unknown) => void;
interface FieldEncoder { name: string; encode: Encoder }
interface FieldDecoder { name: string; wireType: number; repeated: boolean; oneof: string | undefined; read(reader: WireReader): unknown }

/** Collects a message from its end to its start, because the length of a part is known once the part is written. */
class Output {
  private buffer = Buffer.allocUnsafe(512);
  private offset = 512;

  get size(): number { return this.buffer.length - this.offset; }

  private reserve(size: number): void {
    if (this.offset < size) {
      const used = this.size, next = Buffer.allocUnsafe(Math.max(this.buffer.length * 2, used + size));
      this.buffer.copy(next, next.length - used, this.offset);
      this.buffer = next;
      this.offset = next.length - used;
    }
    this.offset -= size;
  }

  varint(value: number | bigint): void {
    this.reserve(varintSize(value));
    writeVarint(this.buffer, this.offset, value);
  }

  bytes(value: Uint8Array): void {
    this.reserve(value.length);
    this.buffer.set(value, this.offset);
  }

  text(value: string): void {
    const size = Buffer.byteLength(value);
    this.reserve(size);
    this.buffer.write(value, this.offset, size);
  }

  /** Removes the bytes that were written last. */
  drop(size: number): void { this.offset += size; }

  finish(): Buffer { return this.buffer.subarray(this.offset); }
}

function integer(value: unknown): number | bigint {
  if (typeof value === "string" && value.length < 16) value = Number(value);
  if (typeof value === "number") {
    if (!Number.isSafeInteger(value)) throw new Error("Invalid protobuf integer");
    return value;
  }
  const exact = typeof value === "bigint" ? value : BigInt(String(value));
  if (exact >= 1n << 64n || exact < -(1n << 63n)) throw new Error("Protobuf integer exceeds 64 bits");
  return exact;
}

function bytes(value: unknown): Uint8Array {
  if (value instanceof Uint8Array) return value;
  if (Array.isArray(value)) return Uint8Array.from(value as number[]);
  if (typeof value !== "string") throw new Error("Invalid protobuf bytes");
  // As in protobuf JSON, text stands for base64.
  if (!/^[A-Za-z0-9+/_-]*={0,2}$/.test(value)) throw new Error("Invalid base64");
  return Buffer.from(value, "base64");
}

/** Writes one value. It returns `false` without writing anything for the default value of the type. */
function valueEncoder(field: CodecField): (output: Output, value: unknown) => boolean {
  switch (field.type) {
    case "TYPE_INT64": case "TYPE_UINT64": case "TYPE_INT32": case "TYPE_UINT32":
      return (output, value) => { const n = integer(value); output.varint(n); return n !== 0 && n !== 0n; };
    case "TYPE_BOOL": return (output, value) => { output.varint(value ? 1 : 0); return Boolean(value); };
    case "TYPE_ENUM": {
      const numbers = new Map([...field.names!].map(([number, name]) => [name, number]));
      return (output, value) => {
        const n = typeof value === "number" ? value : numbers.get(value as string);
        if (n === undefined || !Number.isInteger(n)) throw new Error(`Invalid value for ${field.name}: ${String(value)}`);
        output.varint(n);
        return n !== 0;
      };
    }
    case "TYPE_STRING": return (output, value) => { const text = String(value); output.text(text); return text !== ""; };
    case "TYPE_BYTES": return (output, value) => { const data = bytes(value); output.bytes(data); return data.length !== 0; };
    case "TYPE_MESSAGE": return (output, value) => {
      if (typeof value !== "object" || value === null) throw new Error("Invalid protobuf message for " + field.name);
      field.message!().write(output, value as Record<string, unknown>);
      return true;
    };
    default: throw new Error("Unsupported protobuf type " + field.type);
  }
}

const hasLength = (type: string): boolean => type === "TYPE_STRING" || type === "TYPE_BYTES" || type === "TYPE_MESSAGE";

function fieldEncoder(field: CodecField): Encoder {
  const write = valueEncoder(field), delimited = hasLength(field.type), tag = field.number * 8 + (delimited || field.repeated ? 2 : 0);
  if (!field.repeated) {
    return (output, value) => {
      const start = output.size;
      if (!write(output, value) && !field.oneof) { output.drop(output.size - start); return; }
      if (delimited) output.varint(output.size - start);
      output.varint(tag);
    };
  }
  return (output, value) => {
    if (!Array.isArray(value)) throw new Error("Invalid protobuf list for " + field.name);
    if (!value.length) return;
    const start = output.size;
    for (let i = value.length - 1; i >= 0; i--) {
      const end = output.size;
      write(output, value[i]);
      if (delimited) { output.varint(output.size - end); output.varint(tag); }
    }
    // Numbers share one length.
    if (!delimited) { output.varint(output.size - start); output.varint(tag); }
  };
}

function valueReader(field: CodecField): (reader: WireReader) => unknown {
  switch (field.type) {
    case "TYPE_INT64": return (reader) => reader.int64();
    case "TYPE_UINT64": return (reader) => reader.uint64();
    case "TYPE_INT32": return (reader) => Number(BigInt.asIntN(32, reader.bigint()));
    case "TYPE_UINT32": return (reader) => Number(BigInt.asUintN(32, reader.bigint()));
    case "TYPE_BOOL": return (reader) => reader.bigint() !== 0n;
    case "TYPE_ENUM": return (reader) => { const n = Number(BigInt.asIntN(32, reader.bigint())); return field.names!.get(n) ?? n; };
    case "TYPE_STRING": return (reader) => reader.bytesValue().toString();
    case "TYPE_BYTES": return (reader) => reader.bytesValue();
    case "TYPE_MESSAGE": return (reader) => field.message!().read(reader.message());
    default: throw new Error("Unsupported protobuf type " + field.type);
  }
}

/**
 * Converts between protobuf bytes and plain objects with the field names of the `.proto` file. 64-bit integers are
 * decimal text, enums are names, and fields without a value are left out. It writes no default values, as etcd does.
 */
export class MessageCodec {
  private readonly encoders: FieldEncoder[];
  private readonly decoders: FieldDecoder[] = [];

  constructor(fields: readonly CodecField[]) {
    this.encoders = [...fields].sort((a, b) => b.number - a.number).map((field) => ({ name: field.name, encode: fieldEncoder(field) }));
    for (const field of fields) {
      this.decoders[field.number] = { name: field.name, wireType: hasLength(field.type) ? 2 : 0, repeated: field.repeated,
        oneof: field.oneof, read: valueReader(field) };
    }
  }

  write(output: Output, value: Record<string, unknown>): void {
    for (const { name, encode } of this.encoders) {
      const item = value[name];
      if (item !== undefined && item !== null) encode(output, item);
    }
  }

  read(reader: WireReader): Record<string, unknown> {
    const result: Record<string, unknown> = {};
    while (reader.next()) {
      const field = this.decoders[reader.field];
      if (!field) { reader.skip(); continue; }
      const { name } = field;
      if (field.repeated) {
        const list = (result[name] ??= []) as unknown[];
        if (reader.type === 2 && field.wireType === 0) {
          for (const packed = reader.message(); packed.more; ) list.push(field.read(packed));
          continue;
        }
        if (reader.type !== field.wireType) throw new Error("Invalid protobuf type for " + name);
        list.push(field.read(reader));
        continue;
      }
      if (reader.type !== field.wireType) throw new Error("Invalid protobuf type for " + name);
      result[name] = field.read(reader);
      if (field.oneof) {
        const previous = result[field.oneof] as string | undefined;
        if (previous && previous !== name) delete result[previous];
        result[field.oneof] = name;
      }
    }
    return result;
  }

  encode(value: object): Buffer {
    const output = new Output();
    this.write(output, value as Record<string, unknown>);
    return output.finish();
  }

  decode(data: Buffer): Record<string, unknown> { return this.read(new WireReader(data)); }
}
