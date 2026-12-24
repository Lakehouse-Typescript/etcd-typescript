import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
import test from "node:test";
import loader from "@grpc/proto-loader";
import { codec } from "../dist/protocol/schema.js";

const root = fileURLToPath(new URL("../proto", import.meta.url));
const definitions = loader.loadSync(["etcdserverpb/rpc.proto", "v3electionpb/v3election.proto", "v3lockpb/v3lock.proto"], {
  includeDirs: [root], keepCase: true, longs: String, enums: String, bytes: Buffer, oneofs: true,
});
const messages = Object.keys(definitions).filter((name) => !name.startsWith("google.") && definitions[name].format === "Protocol Buffer 3 DescriptorProto");
const compared = new Set(["version", "create_revision", "mod_revision", "value", "lease"]);
const plain = (value) => JSON.parse(JSON.stringify(value));

let state = 1;
const rnd = (n) => {
  state = (state + 0x6d2b79f5) | 0;
  let t = Math.imul(state ^ (state >>> 15), 1 | state);
  t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
  return Math.floor(((t ^ (t >>> 14)) >>> 0) / 2 ** 32 * n);
};
const integer = (bits, signed) => {
  const value = (BigInt(rnd(2 ** 32)) << 32n | BigInt(rnd(2 ** 32))) & ((1n << BigInt(1 + rnd(bits))) - 1n) || 1n;
  return String(signed && !rnd(5) ? -value : value);
};

/** A random message without fields that have their default value, which protobuf does not send. */
function make(name, depth = 0) {
  const { type } = definitions[name], scope = name.slice(0, name.lastIndexOf(".")), message = {};
  const named = (reference) => definitions[reference] ? reference : definitions[`${name}.${reference}`] ? `${name}.${reference}` : `${scope}.${reference}`;
  // One field of a union is set. The descriptor does not tell which fields of a message belong to it.
  const members = type.oneofDecl.length ? type.field.filter((field) => type.name !== "Compare" || compared.has(field.name)) : [];
  const chosen = members[rnd(members.length)];
  const single = (field) => {
    switch (field.type) {
      case "TYPE_INT64": return integer(63, true);
      case "TYPE_UINT64": return integer(64, false);
      case "TYPE_UINT32": return 1 + rnd(2 ** 32 - 1);
      case "TYPE_INT32": return 1 + rnd(2 ** 31 - 1);
      case "TYPE_BOOL": return true;
      case "TYPE_STRING": return ["a", "é漢🎉", "x".repeat(1 + rnd(300))][rnd(3)];
      case "TYPE_BYTES": return Buffer.from(Array.from({ length: 1 + rnd(rnd(20) ? 20 : 3000) }, () => rnd(256)));
      case "TYPE_ENUM": {
        const { value } = type.enumType.find((item) => item.name === field.typeName) ?? definitions[named(field.typeName)].type;
        const values = value.filter((item) => item.number);
        return values[rnd(values.length)].name;
      }
      case "TYPE_MESSAGE": return depth > 3 ? undefined : make(named(field.typeName), depth + 1);
      default: throw new Error(`${name}.${field.name} has type ${field.type}`);
    }
  };
  for (const field of type.field) {
    if (members.includes(field) ? field !== chosen : !rnd(3)) continue;
    const value = field.label === "LABEL_REPEATED" ? Array.from({ length: rnd(4) }, () => single(field)).filter((item) => item !== undefined) : single(field);
    if (value !== undefined && !(Array.isArray(value) && !value.length)) message[field.name] = value;
  }
  return message;
}

test("messages have the same bytes and values as with protobufjs", { timeout: 60000 }, () => {
  assert.ok(messages.length > 80);
  for (let round = 0; round < 60; round++) {
    for (const name of messages) {
      const message = make(name), encoded = codec(name).encode(message), expected = definitions[name].serialize(message);
      assert.ok(encoded.equals(expected), `${name} ${JSON.stringify(message)}`);
      assert.deepEqual(plain(codec(name).decode(expected)), plain(definitions[name].deserialize(expected)), name);
    }
  }
});

test("damaged messages are rejected", () => {
  const encoded = codec("etcdserverpb.PutRequest").encode({ key: Buffer.from("key"), value: Buffer.alloc(300, 1), lease: "7" });
  for (const length of [1, 3, 6, 100, encoded.length - 1]) {
    assert.throws(() => codec("etcdserverpb.PutRequest").decode(encoded.subarray(0, length)), `cut at ${length}`);
  }
  assert.throws(() => codec("etcdserverpb.RangeRequest").encode({ sort_order: "SIDEWAYS" }));
});

test("fields from a newer version are skipped", () => {
  const known = codec("etcdserverpb.DeleteRangeRequest").encode({ key: Buffer.from("key") });
  // Field 100 as varint, bytes, fixed64 and fixed32.
  const unknown = Buffer.from("a00601" + "a206021122" + "a1060000000000000001" + "a50600000001", "hex");
  assert.deepEqual(codec("etcdserverpb.DeleteRangeRequest").decode(Buffer.concat([unknown, known, unknown])).key, Buffer.from("key"));
});
