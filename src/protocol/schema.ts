import * as grpc from "@grpc/grpc-js";
import * as loader from "@grpc/proto-loader";
import { fileURLToPath } from "node:url";
import { join } from "node:path";
import { EtcdError, RpcCode } from "../core/errors.js";
import { MessageCodec } from "./codec.js";
import { JsonNumber, jsonInteger } from "./json.js";

export type ServiceName = "KV" | "Watch" | "Lease" | "Cluster" | "Maintenance" | "Auth" | "Lock" | "Election";
const packages: Record<ServiceName, string> = {
  KV: "etcdserverpb", Watch: "etcdserverpb", Lease: "etcdserverpb",
  Cluster: "etcdserverpb", Maintenance: "etcdserverpb", Auth: "etcdserverpb",
  Lock: "v3lockpb", Election: "v3electionpb",
};
export const serviceNames = Object.keys(packages) as ServiceName[];
let loaded: Record<ServiceName, grpc.ServiceDefinition> | undefined;
let types: loader.PackageDefinition | undefined;
let health: grpc.ServiceDefinition | undefined;

export function services(): Record<ServiceName, grpc.ServiceDefinition> {
  if (loaded) return loaded;
  const directory = fileURLToPath(new URL("../../proto/", import.meta.url));
  const definition = loader.loadSync([
    join(directory, "etcdserverpb/rpc.proto"),
    join(directory, "v3lockpb/v3lock.proto"),
    join(directory, "v3electionpb/v3election.proto"),
    join(directory, "grpc/health/v1/health.proto"),
  ], { includeDirs: [directory], keepCase: true, longs: String, enums: String, bytes: Buffer, oneofs: true });
  types = definition;
  const root = grpc.loadPackageDefinition(definition);
  const healthNamespace = ((root.grpc as grpc.GrpcObject).health as grpc.GrpcObject).v1 as grpc.GrpcObject;
  const healthConstructor = healthNamespace.Health;
  if (typeof healthConstructor !== "function") throw new Error("Missing gRPC health service");
  health = healthConstructor.service;
  const result = {} as Record<ServiceName, grpc.ServiceDefinition>;
  for (const name of serviceNames) {
    const namespace = root[packages[name]] as grpc.GrpcObject;
    const constructor = namespace[name];
    if (typeof constructor !== "function") throw new Error("Missing gRPC service " + name);
    result[name] = Object.fromEntries(Object.entries(constructor.service).map(([key, method]) =>
      [key, withCodec(method as loader.MethodDefinition<object, object> & grpc.MethodDefinition<object, object>)]));
  }
  loaded = result;
  return result;
}

/** Replaces the serializers of the loader, which copy every message twice. */
function withCodec(definition: loader.MethodDefinition<object, object> & grpc.MethodDefinition<object, object>): grpc.MethodDefinition<object, object> {
  const namespace = definition.path.slice(1, definition.path.lastIndexOf("."));
  const named = (type: loader.MessageTypeDefinition<object, object>) => `${namespace}.${(type.type as MessageDescriptor).name}`;
  const request = named(definition.requestType), response = named(definition.responseType);
  return { ...definition, requestSerialize: (value) => codec(request).encode(value), requestDeserialize: (data) => codec(request).decode(data),
    responseSerialize: (value) => codec(response).encode(value), responseDeserialize: (data) => codec(response).decode(data) };
}

export function healthService(): grpc.ServiceDefinition {
  services();
  return health!;
}

export function method(service: ServiceName, name: string): grpc.MethodDefinition<object, object> {
  const definition = services()[service][name];
  if (!definition) throw new EtcdError(RpcCode.Unimplemented, "Unknown gRPC method " + service + "." + name);
  return definition;
}

interface EnumDescriptor { name: string; value: Array<{ name: string; number: number }> }
interface FieldDescriptor { name: string; number: number; type: string; typeName: string; label: string }
interface MessageDescriptor {
  name: string;
  field: FieldDescriptor[];
  enumType: EnumDescriptor[];
}

/** The `oneof` of a message and its fields. The descriptors of the loader do not connect them. */
const unions: Record<string, { name: string; fields: readonly string[] }> = {
  RequestOp: { name: "request", fields: ["request_range", "request_put", "request_delete_range", "request_txn"] },
  ResponseOp: { name: "response", fields: ["response_range", "response_put", "response_delete_range", "response_txn"] },
  Compare: { name: "target_union", fields: ["version", "create_revision", "mod_revision", "value", "lease"] },
  WatchRequest: { name: "request_union", fields: ["create_request", "cancel_request", "progress_request"] },
};

function descriptor(name: string, namespace: string): MessageDescriptor | undefined {
  const definition = types?.[name] ?? types?.[`${namespace}.${name}`];
  return definition && "format" in definition && definition.format === "Protocol Buffer 3 DescriptorProto"
    ? definition.type as MessageDescriptor : undefined;
}

function enumeration(field: FieldDescriptor, message: MessageDescriptor, namespace: string): EnumDescriptor | undefined {
  const definition = types?.[field.typeName] ?? types?.[`${namespace}.${field.typeName}`];
  return message.enumType.find((e) => e.name === field.typeName) ??
    (definition && "format" in definition && definition.format === "Protocol Buffer 3 EnumDescriptorProto"
      ? definition.type as EnumDescriptor : undefined);
}

function enumZero(field: FieldDescriptor, message: MessageDescriptor, namespace: string): string | undefined {
  return enumeration(field, message, namespace)?.value.find((v) => v.number === 0)?.name;
}

const codecs = new Map<string, MessageCodec>();

/** The codec of a message with its full name. */
export function codec(name: string): MessageCodec {
  let result = codecs.get(name);
  if (!result) {
    services();
    const message = descriptor(name, ""), namespace = name.slice(0, name.lastIndexOf("."));
    if (!message) throw new Error("Unknown protobuf message " + name);
    const union = unions[message.name];
    result = new MessageCodec(message.field.map((field) => {
      let child: MessageCodec | undefined;
      const names = field.type === "TYPE_ENUM" ? enumeration(field, message, namespace) : undefined;
      if (field.type === "TYPE_ENUM" && !names) throw new Error("Unknown protobuf enum " + field.typeName);
      return { name: field.name, number: field.number, type: field.type, repeated: field.label === "LABEL_REPEATED",
        oneof: union?.fields.includes(field.name) ? union.name : undefined,
        names: names && new Map(names.value.map((v) => [v.number, v.name])),
        // A message can contain itself, so its parts are looked up on first use.
        message: () => child ??= codec(types?.[field.typeName] ? field.typeName : `${namespace}.${field.typeName}`) };
    }));
    codecs.set(name, result);
  }
  return result;
}

function inputMessage(value: unknown, message: MessageDescriptor, namespace: string, depth: number): object {
  if (depth > 128 || !value || typeof value !== "object" || Array.isArray(value) || value instanceof JsonNumber) {
    throw new Error("Invalid message");
  }
  const input = value as Record<string, unknown>, result: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
  const union = unions[message.name]?.fields;
  let unionField: string | undefined;
  for (const field of message.field) {
    const camel = field.name.replace(/_([a-z0-9])/g, (_match, letter: string) => letter.toUpperCase());
    if (camel !== field.name && Object.hasOwn(input, camel) && Object.hasOwn(input, field.name)) throw new Error("Duplicate field");
    const item = input[field.name] ?? input[camel];
    if (item === undefined || item === null) continue;
    if (union?.includes(field.name)) {
      if (unionField) throw new Error("Duplicate oneof field");
      unionField = field.name;
    }
    const convert = (entry: unknown): unknown => {
      if (field.type === "TYPE_MESSAGE") {
        const child = descriptor(field.typeName, namespace);
        if (!child) throw new Error("Unknown message");
        const qualified = types?.[field.typeName] ? field.typeName : `${namespace}.${field.typeName}`;
        return inputMessage(entry, child, qualified.slice(0, qualified.lastIndexOf(".")), depth + 1);
      }
      if (field.type === "TYPE_INT64" || field.type === "TYPE_UINT64" || field.type === "TYPE_UINT32") {
        const integer = jsonInteger(entry, field.type.endsWith("64") ? 64 : 32, field.type === "TYPE_INT64");
        return field.type.endsWith("64") ? integer.toString() : Number(integer);
      }
      if (field.type === "TYPE_ENUM") {
        if (entry instanceof JsonNumber) return Number(jsonInteger(entry, 32, true));
        const names = enumeration(field, message, namespace);
        if (typeof entry !== "string" || !names) throw new Error("Invalid enum");
        // The gateway discards unknown enum names along with unknown fields.
        return names.value.some((v) => v.name === entry) ? entry : undefined;
      }
      if (field.type === "TYPE_BYTES") {
        if (typeof entry !== "string" || !/^[A-Za-z0-9+/_-]*={0,2}$/.test(entry) ||
          /[+/]/.test(entry) && /[-_]/.test(entry)) throw new Error("Invalid base64");
        const bare = entry.replace(/=+$/, ""), padding = entry.length - bare.length;
        if (bare.length % 4 === 1 || padding && (entry.length % 4 !== 0 || padding !== (4 - bare.length % 4) % 4)) {
          throw new Error("Invalid base64");
        }
        return Buffer.from(entry, "base64");
      }
      if (field.type === "TYPE_STRING" && typeof entry === "string" || field.type === "TYPE_BOOL" && typeof entry === "boolean") return entry;
      throw new Error("Invalid field");
    };
    if (field.label === "LABEL_REPEATED") {
      if (!Array.isArray(item)) throw new Error("Invalid repeated field");
      result[field.name] = item.map(convert).filter((entry) => entry !== undefined);
    } else {
      const converted = convert(item);
      if (converted !== undefined) result[field.name] = converted;
    }
  }
  return result;
}

export function jsonRequest(service: ServiceName, name: string, value: unknown): object {
  const definition = method(service, name);
  const message = (definition as loader.MethodDefinition<object, object>).requestType.type as MessageDescriptor;
  const namespace = definition.path.slice(1, definition.path.lastIndexOf("."));
  return inputMessage(value, message, namespace, 0);
}

function jsonMessage(value: Record<string, unknown>, message: MessageDescriptor, namespace: string): object {
  const result: Record<string, unknown> = {};
  for (const field of message.field) {
    const item = value[field.name];
    if (item === undefined || item === null) continue;
    const convert = (entry: unknown): unknown => {
      if (field.type === "TYPE_ENUM" && typeof entry === "number") {
        return enumeration(field, message, namespace)?.value.find(({ number }) => number === entry)?.name ?? entry;
      }
      if (field.type !== "TYPE_MESSAGE" || typeof entry !== "object" || entry === null) return entry;
      const child = descriptor(field.typeName, namespace);
      const qualified = types?.[field.typeName] ? field.typeName : `${namespace}.${field.typeName}`;
      return child ? jsonMessage(entry as Record<string, unknown>, child, qualified.slice(0, qualified.lastIndexOf("."))) : entry;
    };
    if (field.label === "LABEL_REPEATED") {
      if (Array.isArray(item) && item.length) result[field.name] = item.map(convert);
      continue;
    }
    const isDefault = field.type === "TYPE_MESSAGE" ? false : field.type === "TYPE_BYTES"
      ? item instanceof Uint8Array ? item.length === 0 : item === ""
      : field.type === "TYPE_STRING" ? item === ""
      : field.type === "TYPE_BOOL" ? item === false
      : field.type === "TYPE_ENUM" ? item === 0 || item === enumZero(field, message, namespace)
      : item === 0 || item === "0";
    if (!isDefault) result[field.name] = convert(item);
  }
  return result;
}

export function jsonResponse(service: ServiceName, name: string, value: Record<string, unknown>): object {
  const definition = method(service, name);
  const message = (definition as loader.MethodDefinition<object, object>).responseType.type as MessageDescriptor;
  const namespace = definition.path.slice(1, definition.path.lastIndexOf("."));
  return jsonMessage(value, message, namespace);
}

export function encodeMessage(name: string, value: Record<string, unknown>): Buffer { return codec(name).encode(value); }

export function decodeMessage(name: string, bytes: Buffer): Record<string, any> { return codec(name).decode(bytes); }
