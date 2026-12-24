import assert from "node:assert/strict";
import { once } from "node:events";
import * as http from "node:http";
import * as http2 from "node:http2";
import * as tls from "node:tls";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { tlsPolicy } from "../dist/core/tls-policy.js";
import { method } from "../dist/protocol/schema.js";
import { createEtcdServer } from "../dist/server/index.js";
import { native, ports, reference } from "./support.mjs";

function request(endpoint, host, origin, method = "GET") {
  return new Promise((resolve, reject) => {
    const call = http.request(endpoint + "/health", { method, headers: { host, origin } }, (response) => {
      response.resume();
      response.once("end", () => resolve({ status: response.statusCode, headers: response.headers }));
    });
    call.once("error", reject);
    call.end();
  });
}

async function checkAccess(instance) {
  const allowed = await request(instance.endpoint, "allowed.example:1234", "https://app.example:8443");
  assert.equal(allowed.status, 200);
  assert.equal(allowed.headers["access-control-allow-origin"], "https://app.example:8443");
  assert.equal(allowed.headers["access-control-allow-methods"], "POST, GET, OPTIONS, PUT, DELETE");
  const other = await request(instance.endpoint, "allowed.example", "https://other.example", "OPTIONS");
  assert.equal(other.status, 200);
  assert.equal(other.headers["access-control-allow-origin"], undefined);
  assert.equal((await request(instance.endpoint, "other.example", "https://app.example:8443")).status, 421);
  const session = http2.connect(instance.endpoint);
  try {
    const [settings] = await once(session, "remoteSettings");
    assert.equal(settings.maxConcurrentStreams, 2);
  } finally { session.close(); }
}

const access = { cors: ["https://app.example:8443"], hostWhitelist: ["allowed.example"], grpcMaxConcurrentStreams: 2 };
test("HTTP access and gRPC stream settings apply locally", async () => {
  const instance = await native(access);
  try { await checkAccess(instance); }
  finally { await instance.close(); }
});

test("HTTP access and gRPC stream settings match upstream", { skip: !process.env.ETCD_REFERENCE_BINARY }, async () => {
  const instance = await reference(access);
  try { await checkAccess(instance); }
  finally { await instance.close(); }
});

function http2Request(session, headers, body) {
  return new Promise((resolve, reject) => {
    const stream = session.request(headers), chunks = [];
    let response, trailers;
    stream.on("response", (value) => { response = value; });
    stream.on("trailers", (value) => { trailers = value; });
    stream.on("data", (chunk) => chunks.push(chunk));
    stream.once("error", reject);
    stream.once("end", () => resolve({ headers: response, trailers, body: Buffer.concat(chunks) }));
    stream.end(body);
  });
}

async function checkHttp2Gateway(instance) {
  const session = http2.connect(instance.endpoint);
  try {
    const key = Buffer.from("/http2-gateway"), value = Buffer.from("shared connection");
    const put = await http2Request(session, { ":method": "POST", ":path": "/v3/kv/put", "content-type": "application/json" },
      JSON.stringify({ key: key.toString("base64"), value: value.toString("base64") }));
    assert.equal(put.headers[":status"], 200, put.body.toString());
    const range = method("KV", "Range"), encoded = range.requestSerialize({ key });
    const frame = Buffer.alloc(5 + encoded.length);
    frame.writeUInt32BE(encoded.length, 1);
    encoded.copy(frame, 5);
    const [grpc, json] = await Promise.all([
      http2Request(session, { ":method": "POST", ":path": range.path, "content-type": "application/grpc", te: "trailers" }, frame),
      http2Request(session, { ":method": "POST", ":path": "/v3/kv/range", "content-type": "application/json" },
        JSON.stringify({ key: key.toString("base64") })),
    ]);
    assert.equal(grpc.headers[":status"], 200);
    assert.equal(grpc.trailers?.["grpc-status"] ?? grpc.headers["grpc-status"], "0");
    assert.equal(range.responseDeserialize(grpc.body.subarray(5)).kvs[0].value.toString(), value.toString());
    assert.equal(json.headers[":status"], 200, json.body.toString());
    assert.equal(JSON.parse(json.body).kvs[0].value, value.toString("base64"));
    const invalid = await http2Request(session, { ":method": "POST", ":path": "/v3/kv/put" }, "{");
    assert.equal(invalid.headers[":status"], 400);
    const watch = session.request({ ":method": "POST", ":path": "/v3/watch", "content-type": "application/json" }, { endStream: false });
    const signal = AbortSignal.timeout(10000);
    try {
      const created = once(watch, "data", { signal });
      watch.write(JSON.stringify({ create_request: { key: key.toString("base64") } }));
      assert.equal(JSON.parse((await created)[0]).result.created, true);
      const event = once(watch, "data", { signal });
      await instance.client.put(key, "watched");
      assert.equal(JSON.parse((await event)[0]).result.events[0].kv.value, Buffer.from("watched").toString("base64"));
    } finally { watch.close(http2.constants.NGHTTP2_CANCEL); }
  } finally { session.destroy(); }
}

test("HTTP/2 multiplexes the gateway and gRPC", { timeout: 30000 }, async () => {
  const instance = await native();
  try { await checkHttp2Gateway(instance); }
  finally { await instance.close(); }
});

async function checkGatewayIntegers(instance) {
  const post = async (path, body) => {
    const response = await fetch(instance.endpoint + path, {
      method: "POST", headers: { "content-type": "application/json" }, body,
    });
    const result = await response.json();
    assert.equal(response.status, 200, JSON.stringify(result));
    return result;
  };
  for (const [literal, id] of [
    ["9007199254740993", "9007199254740993"],
    ["9.007199254740995e15", "9007199254740995"],
    ['"9.007199254740997e15"', "9007199254740997"],
  ]) {
    const grant = await post("/v3/lease/grant", '{"TTL":"3e1","ID":' + literal + '}');
    assert.equal(grant.ID, id);
    assert.equal(grant.TTL, "30");
    const ttl = await post("/v3/lease/timetolive", `{"ID":${literal}}`);
    assert.equal(ttl.ID, id);
    await post("/v3/lease/revoke", `{"ID":${literal}}`);
  }
  for (const body of ['{"TTL":30,"ID":"1.5"}', '{"TTL":30,"ID":"18446744073709551616"}', '{"TTL":30,"ID":"foo"}']) {
    const response = await fetch(instance.endpoint + "/v3/lease/grant", {
      method: "POST", headers: { "content-type": "application/json" }, body,
    });
    assert.equal(response.status, 400, body);
  }
  await post("/v3/kv/range", '{"key":"YQ==","keysOnly":true,"ignored":1.5}');
  await post("/v3/kv/range", '{"key":"YQ==","sortOrder":"UNKNOWN"}');
  const duplicate = await fetch(instance.endpoint + "/v3/kv/txn", {
    method: "POST", headers: { "content-type": "application/json" },
    body: '{"success":[{"requestRange":{"key":"YQ=="},"requestPut":{"key":"YQ=="}}]}',
  });
  assert.equal(duplicate.status, 400);
  assert.deepEqual(await post("/v3/maintenance/defragment", "{}"), {});
  await assert.rejects(instance.client.maintenance.moveLeader("123"), {
    status: 9, message: "etcdserver: bad leader transferee",
  });
}

for (const [name, start, skip] of [
  ["TypeScript", native, false], ["upstream", reference, !process.env.ETCD_REFERENCE_BINARY],
]) {
  test(`debug variables report live runtime and Raft state with ${name}`, { skip, timeout: 30000 }, async () => {
    const instance = await start();
    try {
      const read = async () => {
        const response = await fetch(instance.endpoint + "/debug/vars");
        assert.equal(response.status, 200);
        return response.json();
      };
      await instance.client.put("/debug/vars", "value");
      const variables = await read(), status = await instance.client.maintenance.status();
      assert.ok(Array.isArray(variables.cmdline));
      assert.ok(variables.file_descriptor_limit > 0);
      assert.ok(variables.memstats.Alloc > 0);
      assert.equal(variables["raft.status"].id, BigInt(status.header.member_id).toString(16));
      assert.equal(variables["raft.status"].raftState, "StateLeader");
      assert.ok(variables["raft.status"].commit >= variables["raft.status"].applied);
      assert.equal((await fetch(instance.endpoint + "/debug/vars", { method: "POST" })).status, 405);
    } finally { await instance.close(); }
  });

  test(`gateway preserves 64-bit JSON integers with ${name}`, { skip, timeout: 30000 }, async () => {
    const instance = await start();
    try { await checkGatewayIntegers(instance); }
    finally { await instance.close(); }
  });
}

async function handshake(endpoint, options) {
  const address = new URL(endpoint);
  const socket = tls.connect({ host: address.hostname, port: Number(address.port), rejectUnauthorized: false, ...options });
  try {
    await once(socket, "secureConnect");
    return { protocol: socket.getProtocol(), cipher: socket.getCipher().standardName };
  } finally { socket.destroy(); }
}

test("TLS versions and cipher suites apply to client and peer listeners", { timeout: 15000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-listener-tls-"));
  const [clientPort, peerPort] = await ports(2);
  const client = "https://127.0.0.1:" + clientPort, peer = "https://127.0.0.1:" + peerPort;
  const server = createEtcdServer({ dataDir: directory, listenClientUrls: [client], listenPeerUrl: peer,
    autoTls: true, peerAutoTls: true, tlsMinVersion: "TLS1.2", tlsMaxVersion: "TLS1.2",
    cipherSuites: ["TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256"] });
  try {
    await server.start();
    await server.waitForReady();
    for (const endpoint of [client, peer]) {
      assert.deepEqual(await handshake(endpoint, { minVersion: "TLSv1.2", maxVersion: "TLSv1.2" }),
        { protocol: "TLSv1.2", cipher: "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256" });
      await assert.rejects(handshake(endpoint, { minVersion: "TLSv1.3", maxVersion: "TLSv1.3" }));
      await assert.rejects(handshake(endpoint, { minVersion: "TLSv1.2", maxVersion: "TLSv1.2",
        ciphers: "ECDHE-ECDSA-AES256-GCM-SHA384" }));
    }
  } finally { await server.close(); await rm(directory, { recursive: true, force: true }); }
});

test("TLS and stream settings validate their ranges", () => {
  assert.throws(() => tlsPolicy("TLS1.3", "TLS1.2"), /minimum/);
  assert.throws(() => tlsPolicy("TLS1.3", undefined, ["TLS_AES_128_GCM_SHA256"]), /Cipher suites/);
  assert.throws(() => tlsPolicy("TLS1.1"), /Invalid TLS version/);
  assert.throws(() => tlsPolicy(undefined, undefined, ["unknown"]), /Unsupported TLS cipher/);
});
