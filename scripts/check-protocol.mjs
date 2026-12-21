import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import protobuf from "protobufjs";

const files = [
  "etcdserverpb/rpc.proto", "mvccpb/kv.proto", "authpb/auth.proto",
  "v3lockpb/v3lock.proto", "v3electionpb/v3election.proto",
];

function shapes(root) {
  const result = new Map();
  function visit(object) {
    if (object instanceof protobuf.Type) {
      result.set(object.fullName, { kind: "message", fields: [...object.fieldsArray]
        .sort((a, b) => a.id - b.id).map((field) => ({
          name: field.name, id: field.id, type: field.type, repeated: field.repeated,
          required: field.required, map: field.map, keyType: field.keyType, oneof: field.partOf?.name,
        })) });
    } else if (object instanceof protobuf.Enum) {
      result.set(object.fullName, { kind: "enum", values: object.values });
    } else if (object instanceof protobuf.Service) {
      result.set(object.fullName, { kind: "service", methods: [...object.methodsArray]
        .sort((a, b) => a.name.localeCompare(b.name)).map((method) => ({
          name: method.name, request: method.requestType, response: method.responseType,
          requestStream: method.requestStream, responseStream: method.responseStream,
        })) });
    }
    for (const child of object.nestedArray ?? []) visit(child);
  }
  visit(root);
  return result;
}

async function readShapes(directory, file) {
  const path = new URL(`../${directory}/${file}`, import.meta.url);
  const source = await readFile(path, "utf8");
  return shapes(protobuf.parse(source, { keepCase: true }).root);
}

const counts = { messages: 0, fields: 0, enums: 0, services: 0, methods: 0 };
for (const file of files) {
  const upstream = await readShapes("upstream/v3.7.0", file);
  const runtime = await readShapes("proto", file);
  assert.deepEqual([...runtime.keys()].sort(), [...upstream.keys()].sort(), fileURLToPath(new URL(`../proto/${file}`, import.meta.url)));
  for (const [name, shape] of upstream) {
    assert.deepEqual(runtime.get(name), shape, `${file} ${name}`);
    if (shape.kind === "message") { counts.messages++; counts.fields += shape.fields.length; }
    if (shape.kind === "enum") counts.enums++;
    if (shape.kind === "service") { counts.services++; counts.methods += shape.methods.length; }
  }
}

const expectedRoutes = new Map();
for (const file of ["etcdserverpb/rpc.proto", "v3lockpb/v3lock.proto", "v3electionpb/v3election.proto"]) {
  const source = await readFile(new URL(`../upstream/v3.7.0/${file}`, import.meta.url), "utf8");
  const services = [...source.matchAll(/service\s+(\w+)\s*\{/g)];
  for (const rpc of source.matchAll(/rpc\s+(\w+)\s*\([^)]*\)\s*returns\s*\([^)]*\)\s*\{([\s\S]*?)(?=\n\s*rpc\s|\n\})/g)) {
    const service = services.findLast((entry) => entry.index < rpc.index)?.[1];
    assert.ok(service, `${file} ${rpc[1]}`);
    for (const route of rpc[2].matchAll(/post:\s*"([^"]+)"/g)) expectedRoutes.set(route[1], [service, rpc[1]]);
  }
}
const gateway = await readFile(new URL("../src/server/gateway.ts", import.meta.url), "utf8");
const routeTable = gateway.match(/const routes: Record<string, Route> = \{([\s\S]*?)\n\};/)?.[1];
assert.ok(routeTable, "Missing gateway routes");
const routes = [...routeTable.matchAll(/"(\/v3\/[^"]+)":\s*\["(\w+)",\s*"(\w+)"\]/g)];
const actualRoutes = new Map(routes.map((route) => [route[1], [route[2], route[3]]]));
assert.equal(actualRoutes.size, routes.length, "Duplicate gateway route");
assert.deepEqual([...actualRoutes].sort(), [...expectedRoutes].sort(), "Gateway routes");
process.stdout.write(`Matched etcd v3.7.0 wire schema ${JSON.stringify({ ...counts, gatewayRoutes: actualRoutes.size })}\n`);
