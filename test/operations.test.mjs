import assert from "node:assert/strict";
import { once } from "node:events";
import fs, { closeSync, mkdtempSync, openSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { connect, constants } from "node:http2";
import { createRequire, syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { gunzipSync } from "node:zlib";
import * as grpc from "@grpc/grpc-js";
import { MvccStore } from "../dist/core/mvcc.js";
import { healthService, method } from "../dist/protocol/schema.js";
import { readFields, wireBytes } from "../dist/protocol/wire.js";
import { createEtcdServer } from "../dist/server/index.js";
import { serverLogger } from "../dist/server/logging.js";
import { BoltReader } from "../dist/storage/bolt.js";
import { exportEtcdSnapshot } from "../dist/storage/export.js";
import { native, ports, retry, url } from "./support.mjs";

test("secure metrics listeners require client TLS credentials", () => {
  assert.throws(() => createEtcdServer({ dataDir: ".", listenMetricsUrls: ["https://127.0.0.1:2381"] }),
    /client TLS key\/cert \(--cert-file, --key-file\) must be provided for metrics secure url/);
});

test("physical compaction preserves logical reads and canonical snapshots while batching", async () => {
  const store = new MvccStore(() => false, 128, true, { batchLimit: 1, sleepMs: 20 });
  const key = (i) => Buffer.from("key-" + i);
  for (let version = 0; version < 4; version++) {
    for (let i = 0; i < 4; i++) store.put({ key: key(i), value: Buffer.from(String(version)) });
  }
  const before = store.sizeInBytes;
  const revision = store.revision - 3n;
  store.compact(revision);
  assert.equal(store.sizeInBytes, before);
  assert.throws(() => store.range({ key: key(0), revision: "2" }), { status: 11 });
  const canonical = store.snapshot();
  const restored = new MvccStore();
  restored.restore(canonical);
  assert.deepEqual(restored.history(), store.history());
  for (let i = 0; i < 4; i++) assert.equal(Buffer.from(store.range({ key: key(i) }).kvs[0].value).toString(), "3");
  store.put({ key: key(0), value: Buffer.from("new") });
  store.compact(store.revision - 1n);
  const hold = setInterval(() => {}, 1000);
  try { await store.waitCompaction(); }
  finally { clearInterval(hold); store.stopCompaction(); }
  assert.ok(store.sizeInBytes < before);
  assert.equal(Buffer.from(store.range({ key: key(0) }).kvs[0].value).toString(), "new");
  const after = new MvccStore();
  after.restore(store.snapshot());
  assert.deepEqual(after.history(), store.history());
});

test("restoring during compaction cancels the old worker", async () => {
  const store = new MvccStore(() => false, 128, true, { batchLimit: 1, sleepMs: 30 });
  for (let i = 0; i < 8; i++) {
    store.put({ key: Buffer.from("key-" + i), value: Buffer.from("old") });
    store.put({ key: Buffer.from("key-" + i), value: Buffer.from("new") });
  }
  store.compact(store.revision - 1n);
  const snapshot = store.snapshot();
  await new Promise((resolve) => setImmediate(resolve));
  store.restore(snapshot);
  const size = store.sizeInBytes;
  await delay(80);
  assert.equal(store.sizeInBytes, size);
  assert.deepEqual(store.snapshot(), snapshot);
  await store.waitCompaction();
  store.stopCompaction();
});

test("physical compaction waits for its own revision and releases cancelled waiters", async () => {
  const store = new MvccStore(() => false, 128, true, { batchLimit: 1, sleepMs: 15 });
  for (let version = 0; version < 3; version++) {
    for (let i = 0; i < 5; i++) store.put({ key: Buffer.from("key-" + i), value: Buffer.from(String(version)) });
  }
  const firstRevision = store.revision - 5n;
  store.compact(firstRevision);
  const first = store.waitCompaction(firstRevision);
  await new Promise((resolve) => setImmediate(resolve));
  const secondRevision = store.revision - 1n;
  store.compact(secondRevision);
  const second = store.waitCompaction(secondRevision);
  const cancelled = assert.rejects(second, /Compaction stopped/);
  const hold = setInterval(() => {}, 1000);
  try {
    await first;
    assert.ok(store.compactFinished >= firstRevision && store.compactFinished < secondRevision);
    store.stopCompaction();
    await cancelled;
  } finally { clearInterval(hold); store.stopCompaction(); }
});

test("log rotation compresses and retains the configured backups", async () => {
  const directory = mkdtempSync(join(tmpdir(), "etcd-rotation-")), path = join(directory, "server.log");
  try {
    writeFileSync(path, Buffer.alloc(1024 * 1024, 65));
    const log = serverLogger({ outputs: [path], rotation: true,
      rotationConfig: '{"maxsize":1,"maxbackups":1,"compress":true}' });
    log("raft.quorum_lost", { term: 1 });
    await retry(async () => {
      const backups = readdirSync(directory).filter((name) => name.endsWith(".gz"));
      assert.equal(backups.length, 1);
      assert.equal(gunzipSync(readFileSync(join(directory, backups[0]))).length, 1024 * 1024);
    });
    await delay(5);
    writeFileSync(path, Buffer.alloc(1024 * 1024, 66));
    log("raft.quorum_lost", { term: 2 });
    await retry(async () => {
      const backups = readdirSync(directory).filter((name) => name.endsWith(".gz"));
      assert.equal(backups.length, 1);
      assert.equal(gunzipSync(readFileSync(join(directory, backups[0])))[0], 66);
    });
    assert.equal(JSON.parse(readFileSync(path, "utf8")).term, 2);
    assert.throws(() => serverLogger({ outputs: [path], rotation: true, rotationConfig: "bad" }), /rotation/);
    assert.throws(() => serverLogger({ outputs: ["stderr"], rotation: true }), /rotation/);
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test("extensive metrics and slow request logging observe real operations", { timeout: 60000 }, async () => {
  const events = [];
  const instance = await native({ metrics: "extensive", warningApplyDurationMs: 1,
    warningUnaryRequestDurationMs: 1, log: (event, fields) => events.push({ event, fields }) });
  try {
    const apply = instance.server.raft.state.apply.bind(instance.server.raft.state);
    instance.server.raft.state.apply = (command) => {
      const end = performance.now() + 3;
      while (performance.now() < end) {}
      return apply(command);
    };
    await instance.client.put("metric-key", "value");
    const response = await fetch(instance.endpoint + "/metrics");
    const metrics = await response.text();
    assert.match(metrics, /# TYPE grpc_server_handling_seconds histogram/);
    assert.match(metrics, /grpc_server_handling_seconds_count\{[^\n]*grpc_method="Put"/);
    assert.ok(events.some(({ event }) => event === "raft.apply_slow"));
    assert.ok(events.some(({ event }) => event === "grpc.request_slow"));
  } finally { await instance.close(); }
});

test("lock acquisition deadlines include time spent waiting for another session", { timeout: 60000 }, async () => {
  const instance = await native();
  let first, second;
  try {
    first = await instance.client.session(30);
    second = await instance.client.session(30);
    const owner = instance.client.mutex("/deadline-lock", first);
    const contender = instance.client.mutex("/deadline-lock", second);
    await owner.lock();
    await assert.rejects(contender.lock({ timeoutMs: 200 }), { status: grpc.status.DEADLINE_EXCEEDED });
    assert.equal((await instance.client.getPrefix("/deadline-lock/")).kvs.length, 1);
    await owner.unlock();
    await contender.lock({ timeoutMs: 5000 });
    await contender.unlock();
  } finally {
    await Promise.all([first?.close(), second?.close()]);
    await instance.close();
  }
});

test("unsafe no-fsync skips WAL and backend synchronization", { timeout: 60000 }, async () => {
  const original = fs.fsyncSync;
  let calls = 0;
  fs.fsyncSync = (...args) => { calls++; return original(...args); };
  syncBuiltinESMExports();
  try {
    for (const unsafeNoFsync of [false, true]) {
      calls = 0;
      const instance = await native({ unsafeNoFsync });
      try {
        await instance.client.put("durability-key", "value");
        await instance.client.maintenance.defragment();
      } finally { await instance.close(); }
      if (unsafeNoFsync) assert.equal(calls, 0);
      else assert.ok(calls > 0);
    }
  } finally { fs.fsyncSync = original; syncBuiltinESMExports(); }
});

test("bootstrap defragmentation shrinks a padded backend", { timeout: 60000 }, async () => {
  const directory = mkdtempSync(join(tmpdir(), "etcd-bootstrap-defrag-"));
  const [clientPort, peerPort] = await ports(2);
  const options = { name: "defrag", dataDir: directory, listenClientUrls: [url(clientPort)], listenPeerUrl: url(peerPort) };
  let server;
  try {
    server = createEtcdServer(options);
    await server.start();
    await server.waitForReady();
    const snapshot = server.raft.exportSnapshot();
    await server.close();
    const path = join(directory, "member", "snap", "db");
    const padded = exportEtcdSnapshot(snapshot, 2 * 1024 * 1024);
    writeFileSync(path, padded);
    assert.ok(new BoltReader(padded).size().total >= 2 * 1024 * 1024);
    const events = [];
    server = createEtcdServer({ ...options, bootstrapDefragThresholdMegabytes: 1, log: (event) => events.push(event) });
    await server.start();
    await server.waitForReady();
    assert.ok(readFileSync(path).length < padded.length);
    assert.ok(events.includes("storage.bootstrap_defragmented"));
  } finally { await server?.close(); rmSync(directory, { recursive: true, force: true }); }
});

test("memory locking pins and releases the backend when the platform permits it", { timeout: 60000 }, async (t) => {
  if (process.platform !== "linux") return t.skip("Linux memory accounting required");
  const nativeLock = createRequire(import.meta.url)("../build/Release/etcd_lock.node");
  const directory = mkdtempSync(join(tmpdir(), "etcd-mlock-")), path = join(directory, "probe");
  const locked = () => Number(/VmLck:\s+(\d+)/.exec(readFileSync("/proc/self/status", "utf8"))?.[1] ?? 0);
  try {
    writeFileSync(path, Buffer.alloc(4096));
    const fd = openSync(path, "r");
    try {
      const pin = nativeLock.pinFile(fd);
      nativeLock.releaseFile(pin);
    } catch (error) {
      if (error.code === "ELOCKMEM") return t.skip("Memory locking is unavailable");
      throw error;
    } finally { closeSync(fd); }
    const before = locked();
    const instance = await native({ memoryMlock: true });
    try {
      await instance.client.maintenance.defragment();
      assert.ok(locked() > before);
    } finally { await instance.close(); }
    assert.equal(locked(), before);
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test("gRPC keepalive enforcement rejects excessive pings", { timeout: 60000 }, async () => {
  const instance = await native({ grpcKeepAliveMinTimeMs: 200 });
  const session = connect(instance.endpoint);
  session.on("error", () => {});
  try {
    const health = healthService().Watch;
    const stream = session.request({ ":method": "POST", ":path": health.path, "content-type": "application/grpc", te: "trailers" });
    stream.on("error", () => {});
    const payload = health.requestSerialize({ service: "" });
    const frame = Buffer.alloc(5);
    frame.writeUInt32BE(payload.length, 1);
    stream.end(Buffer.concat([frame, payload]));
    await once(stream, "data");
    const goaway = once(session, "goaway");
    for (let i = 0; i < 6 && !session.closed && !session.destroyed; i++) {
      try {
        await new Promise((resolve, reject) => session.ping((error) => error ? reject(error) : resolve()));
      } catch { break; }
    }
    const [code, , opaque] = await goaway;
    assert.equal(code, constants.NGHTTP2_ENHANCE_YOUR_CALM);
    assert.equal(opaque.toString(), "too_many_pings");
    stream.close();
  } finally { session.destroy(); await instance.close(); }
});

test("OTLP tracing preserves sampled parents and exports service attributes", { timeout: 60000 }, async () => {
  const received = [];
  const collector = new grpc.Server();
  const bytes = (value) => Buffer.from(value);
  collector.addService({ Export: { path: "/opentelemetry.proto.collector.trace.v1.TraceService/Export",
    requestStream: false, responseStream: false, requestSerialize: bytes, requestDeserialize: bytes,
    responseSerialize: bytes, responseDeserialize: bytes } }, {
    Export(call, callback) { received.push(call.request); callback(null, Buffer.alloc(0)); },
  });
  const port = await new Promise((resolve, reject) => collector.bindAsync("127.0.0.1:0",
    grpc.ServerCredentials.createInsecure(), (error, value) => error ? reject(error) : resolve(value)));
  let instance, raw;
  try {
    instance = await native({ tracing: { enabled: true, address: "127.0.0.1:" + port,
      serviceName: "trace-test", instanceId: "member-test", samplingRatePerMillion: 0 } });
    raw = new grpc.Client(new URL(instance.endpoint).host, grpc.credentials.createInsecure());
    const put = method("KV", "Put");
    const traceId = "1234567890abcdef1234567890abcdef", parentId = "1234567890abcdef";
    for (const sampled of ["01", "00"]) {
      const metadata = new grpc.Metadata();
      metadata.set("traceparent", "00-" + traceId + "-" + parentId + "-" + sampled);
      await new Promise((resolve, reject) => raw.makeUnaryRequest(put.path, put.requestSerialize, put.responseDeserialize,
        { key: Buffer.from("trace-" + sampled), value: Buffer.from("value") }, metadata,
        { deadline: Date.now() + 10000 }, (error) => error ? reject(error) : resolve()));
    }
    raw.close(); raw = undefined;
    await instance.close(); instance = undefined;
    assert.ok(received.length);
    const resources = received.flatMap((request) => readFields(request).get(1) ?? []).map(readFields);
    const attributes = new Map();
    const spans = [];
    for (const resource of resources) {
      for (const attribute of readFields(wireBytes(resource, 1)).get(1) ?? []) {
        const fields = readFields(attribute);
        attributes.set(wireBytes(fields, 1).toString(), wireBytes(readFields(wireBytes(fields, 2)), 1).toString());
      }
      for (const scope of resource.get(2) ?? []) {
        for (const span of readFields(scope).get(2) ?? []) spans.push(readFields(span));
      }
    }
    assert.equal(attributes.get("service.name"), "trace-test");
    assert.equal(attributes.get("service.instance.id"), "member-test");
    const server = spans.find((span) => wireBytes(span, 5).toString().endsWith("/Put"));
    const operation = spans.find((span) => wireBytes(span, 5).toString() === "put");
    assert.ok(server && operation);
    assert.equal(wireBytes(server, 1).toString("hex"), traceId);
    assert.equal(wireBytes(server, 4).toString("hex"), parentId);
    assert.equal(wireBytes(operation, 4).toString("hex"), wireBytes(server, 2).toString("hex"));
    assert.equal(spans.length, 2);
  } finally {
    raw?.close();
    await instance?.close();
    await new Promise((resolve) => collector.tryShutdown(resolve));
  }
});
