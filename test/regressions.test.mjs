import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import fs from "node:fs";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import * as grpc from "@grpc/grpc-js";
import { EtcdError, isEtcdError } from "etcd-typescript/errors";
import { compare, EtcdClient, isEtcdError as fromRoot, op, Session } from "../dist/index.js";
import { LeaseStore } from "../dist/core/leases.js";
import { SimpleTokenStore, AuthStore } from "../dist/core/auth.js";
import { nativeBindings } from "../dist/core/native.js";
import { MvccStore, validateTxn } from "../dist/core/mvcc.js";
import { EtcdState } from "../dist/core/state.js";
import { decodeInternalRequest, encodeInternalRequest } from "../dist/raft/requests.js";
import { EtcdPeerTransport } from "../dist/raft/etcd-peer.js";
import { Raft } from "../dist/raft/node.js";
import { EtcdWal } from "../dist/storage/wal.js";
import { identityFor } from "../dist/server/config.js";
import { createEtcdServer } from "../dist/server/index.js";
import { enforceKeepalive } from "../dist/server/keepalive.js";
import { services } from "../dist/protocol/schema.js";
import { native, ports, url } from "./support.mjs";

const b = (value) => Buffer.from(value);

test("snapshot delivery continues without a separate Raft response", async () => {
  const member = { id: "2", name: "n2", peerUrls: ["http://127.0.0.1:2380"], clientUrls: [], learner: false };
  const snapshot = { index: 10, term: 1, configuration: { members: [member] }, state: new EtcdState().snapshot() };
  const peer = new EtcdPeerTransport("1", "1", new URL("http://127.0.0.1:2381"));
  let sent = false;
  peer.postData = async (id, path, data, contentType) => {
    assert.equal(id, member.id);
    assert.equal(path, "/raft/snapshot");
    assert.equal(contentType, "application/octet-stream");
    assert.ok(data.length > 8);
    sent = true;
  };
  try {
    assert.deepEqual(await peer.snapshot(member, { term: 2, leaderId: "1", snapshot }), { term: 2, index: 10 });
    assert.equal(sent, true);
  } finally { peer.close(); }
});

test("a delivered snapshot counts toward quorum only after an append acknowledgment", { timeout: 2000 }, async () => {
  const member = { id: "2", name: "n2", peerUrls: ["http://127.0.0.1:2380"], clientUrls: [], learner: false };
  let appendStarted, finishAppend;
  const started = new Promise((resolve) => { appendStarted = resolve; });
  const gate = new Promise((resolve) => { finishAppend = resolve; });
  const raft = Object.assign(Object.create(Raft.prototype), {
    id: "1", role: "leader", config: { members: [member] }, hard: { term: 2, commitIndex: 10 },
    snap: { index: 10, term: 1 }, logBase: 10, logBaseTerm: 1, entries: [{ index: 11, term: 2 }],
    next: new Map([["2", 2]]), matched: new Map([["2", 2]]), replicating: new Set(),
    log() {}, recordAck() {}, advanceCommit() {},
    options: { transport: {
      async snapshot() { return { term: 2, index: 10 }; },
      async append(_member, request) {
        appendStarted();
        assert.equal(request.previousIndex, 10);
        await gate;
        return { term: 2, success: true, nextIndex: 12 };
      },
    } },
  });
  const replication = raft.replicate(member);
  await started;
  assert.equal(raft.matched.get(member.id), 2);
  finishAppend();
  await replication;
  assert.equal(raft.matched.get(member.id), 11);
});

test("committed lease expiry agrees across clocks and wire formats", () => {
  const removed = [[], []];
  const stores = removed.map((events) => new LeaseStore((id) => events.push(id)));
  stores[0].grant(7n, 2n, 1000n);
  stores[1].grant(7n, 2n, 1000n);
  assert.equal(stores[0].renew(7n, 2999n), 2n);
  assert.equal(stores[1].renew(7n, 3000n), 0n);
  const command = { kind: "leaseExpire", id: "7", deadline: "4999", now: "4999" };
  const decoded = decodeInternalRequest(encodeInternalRequest({ command }));
  assert.equal(decoded.entry.command.kind, "leaseRevoke");
  stores[0].expire(7n);
  stores[1].revoke(BigInt(decoded.entry.command.id));
  assert.deepEqual(removed, [[7n], [7n]]);
  assert.equal(stores[0].count, stores[1].count);
});

test("transaction limits are checked at ingress and do not change committed results", () => {
  const request = { success: ["a", "b"].map((key) => ({ request_put: { key: b(key), value: b(key) } })) };
  assert.throws(() => validateTxn(request, 1), /too many operations/);
  validateTxn(request, 2);
  const states = [new EtcdState(1), new EtcdState(128)];
  for (const state of states) state.apply({ command: { kind: "txn", request } });
  assert.deepEqual(states[0].snapshot().mvcc, states[1].snapshot().mvcc);
  assert.equal(states[0].mvcc.keyCount, 2);
});

test("indexed ranges and revisions survive deletion, compaction and restore", async () => {
  const store = new MvccStore(undefined, 128, true, { batchLimit: 1000 });
  const keys = [Buffer.from([0, 255]), b("a"), b("a\0"), b("b"), Buffer.from([255])];
  for (const key of [...keys].reverse()) store.put({ key, value: key });
  const original = store.revision;
  store.delete({ key: b("a") });
  store.put({ key: b("a"), value: b("new") });
  const all = { key: Buffer.from([0]), range_end: Buffer.from([0]) };
  assert.deepEqual(store.range(all).kvs.map((kv) => kv.key), keys);
  assert.equal(store.range({ key: b("a"), revision: original.toString() }).kvs[0].value.toString(), "a");
  assert.deepEqual(store.range({ key: b("a"), range_end: b("b") }).kvs.map((kv) => kv.key), [b("a"), b("a\0")]);
  store.compact(original);
  await store.waitCompaction();
  const restored = new MvccStore();
  restored.restore(store.snapshot());
  assert.deepEqual(restored.range(all).kvs, store.range(all).kvs);
  assert.deepEqual(restored.replay(original + 1n), store.replay(original + 1n));
  assert.equal(restored.replay(restored.revision + 1n).length, 0);
  store.stopCompaction();
  restored.stopCompaction();
});

test("descending pages skip deleted keys across index chunks and respect exclusive ends", () => {
  const store = new MvccStore();
  const key = (i) => Buffer.from([i >> 8, i & 255]);
  for (let i = 0; i < 1030; i++) store.put({ key: key(i) });
  store.delete({ key: key(511) });
  store.delete({ key: key(512) });
  const page = { key: key(507), range_end: key(515), sort_order: "DESCEND", limit: "3" };
  const result = store.range(page);
  assert.deepEqual(result.kvs.map((kv) => kv.key), [514, 513, 510].map(key));
  assert.equal(result.count, "6");
  assert.equal(result.more, true);

  const boundary = store.range({ ...page, range_end: key(512), limit: "4" });
  assert.deepEqual(boundary.kvs.map((kv) => kv.key), [510, 509, 508, 507].map(key));
  assert.equal(boundary.more, false);
  assert.deepEqual(store.range({ ...page, range_end: b("\0") }).kvs.map((kv) => kv.key), [1029, 1028, 1027].map(key));
  assert.deepEqual(store.range({ ...page, range_end: key(507) }).kvs, []);
});

test("filtered pages count the entire range but only signal more for matching keys", () => {
  const store = new MvccStore();
  for (const name of ["a", "b", "c", "d", "e"]) store.put({ key: b(name) });
  const before = store.revision.toString();
  store.put({ key: b("b") });
  store.put({ key: b("d") });
  const page = { key: b("a"), range_end: b("f"), limit: "2", max_mod_revision: before };
  for (const sort_order of ["ASCEND", "DESCEND"]) {
    const result = store.range({ ...page, sort_order });
    assert.equal(result.count, "5");
    assert.equal(result.more, true);
    assert.deepEqual(result.kvs.map((kv) => kv.key.toString()), sort_order === "ASCEND" ? ["a", "c"] : ["e", "c"]);
    const last = store.range({ ...page, sort_order, max_create_revision: "5" });
    assert.equal(last.more, false);
    assert.equal(last.kvs.length, 2);
    assert.equal(last.count, "5");
  }
});

test("pinned pages filter and sort the versions visible at the requested revision", () => {
  const store = new MvccStore();
  for (const name of ["a", "b", "c", "d", "e"]) store.put({ key: b(name), value: b(name) });
  const revision = store.revision;
  store.delete({ key: b("b") });
  store.put({ key: b("c"), value: b("changed") });
  store.put({ key: b("c\0") });
  store.put({ key: b("e"), value: b("changed") });

  const page = { key: b("b"), range_end: b("f"), revision, limit: 2, max_mod_revision: 5 };
  for (const sort_order of ["ASCEND", "DESCEND"]) {
    const result = store.range({ ...page, sort_order });
    assert.equal(result.header.revision, store.revision.toString());
    assert.equal(result.count, "4");
    assert.equal(result.more, true);
    assert.deepEqual(result.kvs.map((kv) => kv.value.toString()), sort_order === "ASCEND" ? ["b", "c"] : ["d", "c"]);
    const last = store.range({ ...page, sort_order, min_create_revision: 4 });
    assert.equal(last.count, "4");
    assert.equal(last.more, false);
    assert.equal(last.kvs.length, 2);
  }
  const count = store.range({ ...page, count_only: true, sort_target: "VALUE" });
  assert.equal(count.count, "4");
  assert.equal(count.more, false);
  assert.deepEqual(count.kvs, []);
});

test("a pinned page stops scanning at its limit and a count skips the page scan", () => {
  const store = new MvccStore();
  for (const name of ["a", "b", "c", "d"]) store.put({ key: b(name) });
  const page = { key: b("a"), range_end: b("e"), revision: store.revision, limit: 2 };
  store.put({ key: b("other") });
  const scan = store.index.scan.bind(store.index);
  let visits = 0;
  store.index.scan = (start, end, visit) => scan(start, end, (item) => {
    visits++;
    return visit(item);
  });
  assert.equal(store.range({ ...page, count_only: true }).count, "4");
  assert.equal(visits, 0);
  assert.equal(store.range(page).kvs.length, 2);
  assert.equal(visits, 2);
});

test("transaction pages merge pending puts and deletes in byte order at the requested revision", () => {
  const store = new MvccStore();
  const key = (i) => Buffer.from([i >> 8, i & 255]);
  for (let i = 0; i < 1030; i += 2) store.put({ key: key(i), value: key(i) });
  store.delete({ key: key(1022) });
  const revision = store.revision;
  const page = { rangeEnd: key(1029), limit: 4 };
  const read = (options) => op.range(key(1019), { ...page, ...options });
  const result = store.txn({ success: [
    op.put(key(1029), "outside"), op.put(key(1027), "tail"), op.put(key(1022), "recreated"),
    op.put(key(1020), "updated"), op.put(key(1019), "head"), op.delete(key(1024)),
    read(), read({ sortOrder: "DESCEND" }), read({ revision }), read({ countOnly: true }),
    read({ minModRevision: revision + 1n, limit: 3 }), read({ maxModRevision: revision }),
    read({ rangeEnd: key(1020) }), read({ rangeEnd: key(1018) }),
  ] });
  const pages = result.responses.slice(6).map((r) => r.response_range);
  const check = (i, keys, more, count = 6) => {
    assert.deepEqual(pages[i].kvs.map((kv) => kv.key), keys.map(key));
    assert.equal(pages[i].count, String(count));
    assert.equal(pages[i].more, more);
    assert.equal(pages[i].header.revision, String(revision + 1n));
  };
  check(0, [1019, 1020, 1022, 1026], true);
  assert.equal(pages[0].kvs[1].value.toString(), "updated");
  check(1, [1028, 1027, 1026, 1022], true);
  check(2, [1020, 1024, 1026, 1028], false, 4);
  check(3, [], false);
  check(4, [1019, 1020, 1022], true);
  check(5, [1026, 1028], false);
  check(6, [1019], false, 1);
  check(7, [], false, 0);
  assert.deepEqual(store.range(read().request_range), pages[0]);
});

test("small transaction reads and failed comparisons stop scanning the index early", () => {
  const store = new MvccStore();
  for (let i = 0; i < 1024; i++) store.put({ key: b("/" + String(i).padStart(4, "0")), value: b("v") });
  let visits = 0;
  for (const name of ["scan", "scanReverse"]) {
    const scan = store.index[name].bind(store.index);
    store.index[name] = (start, end, visit) => scan(start, end, (item) => {
      visits++;
      return visit(item);
    });
  }
  const read = (options) => {
    visits = 0;
    const result = store.txn({ success: [op.put("/0500", "new"), op.range("/", { prefix: true, limit: 2, ...options })] });
    const page = result.responses[1].response_range;
    assert.equal(page.count, "1024");
    assert.equal(page.kvs.length, options.countOnly ? 0 : 2);
  };
  read({ countOnly: true });
  assert.equal(visits, 0);
  read({ sortOrder: "DESCEND" });
  assert.equal(visits, 2);
  read({ revision: store.revision });
  assert.equal(visits, 2);
  read({ minModRevision: 2 });
  assert.equal(visits, 3);
  read({ sortTarget: "VALUE" });
  assert.equal(visits, 3);
  visits = 0;
  const result = store.txn({ compare: [compare("/", "VALUE", "EQUAL", "mismatch", { prefix: true })] });
  assert.equal(result.succeeded, false);
  assert.equal(visits, 1);
});

test("pinned counts survive a chunk split, recreation, compaction and restore", async () => {
  const store = new MvccStore();
  const key = (i) => Buffer.from([i >> 8, i & 255]);
  for (let i = 0; i < 1024; i += 2) store.put({ key: key(i) });
  const original = store.revision;
  store.delete({ key: key(1022) });
  const deleted = store.revision;
  const all = { key: key(0), range_end: b("\0"), count_only: true };
  // Cache the full chunk, then split it with an insertion to the left of the deleted key.
  assert.equal(store.range({ ...all, revision: original }).count, "512");
  store.put({ key: key(1) });
  assert.equal(store.range({ ...all, revision: original }).count, "512");
  store.put({ key: key(1022) });
  const check = (reader) => {
    assert.equal(reader.range(all).count, "513");
    assert.equal(reader.range({ ...all, revision: deleted }).count, "511");
    assert.equal(reader.range({ ...all, revision: original }).count, "512");
    const page = reader.range({ ...all, revision: original, count_only: false, sort_order: "DESCEND", limit: 1 });
    assert.equal(page.count, "512");
    assert.equal(page.more, true);
    assert.equal(page.kvs[0].create_revision, original.toString());
  };
  check(store);
  store.compact(original);
  await store.waitCompaction();
  check(store);
  const restored = new MvccStore();
  restored.restore(store.snapshot());
  check(restored);
});

test("stale WAL temporary files are recovered at startup", () => {
  const directory = fs.mkdtempSync(join(tmpdir(), "etcd-stale-wal-"));
  const identity = identityFor({});
  let wal;
  try {
    const temp = join(directory, "0000000000000000-0000000000000000.wal.tmp");
    fs.writeFileSync(temp, "interrupted");
    wal = new EtcdWal(directory, identity);
    assert.equal(fs.existsSync(temp), false);
    wal.close();
    wal = new EtcdWal(directory, identity);
    assert.equal(wal.hard.term, 0);
  } finally { wal?.close(); fs.rmSync(directory, { recursive: true, force: true }); }
});

test("a locked WAL temporary file is left in place", () => {
  const directory = fs.mkdtempSync(join(tmpdir(), "etcd-locked-wal-"));
  const temp = join(directory, "0000000000000000-0000000000000000.wal.tmp");
  let fd = fs.openSync(temp, "wx+");
  let wal;
  try {
    nativeBindings().lock(fd);
    assert.throws(() => new EtcdWal(directory, identityFor({})), { code: "ELOCKED" });
    assert.equal(fs.existsSync(temp), true);
    fs.closeSync(fd);
    fd = -1;
    wal = new EtcdWal(directory, identityFor({}));
    assert.equal(fs.existsSync(temp), false);
  } finally {
    if (fd >= 0) fs.closeSync(fd);
    wal?.close();
    fs.rmSync(directory, { recursive: true, force: true });
  }
});

test("partial WAL writes and fsync failures require recovery before further writes", () => {
  for (const fault of ["write", "sync"]) {
    const directory = fs.mkdtempSync(join(tmpdir(), "etcd-failed-wal-"));
    const identity = identityFor({});
    const hard = { term: 1, votedFor: null, commitIndex: 1 };
    const entry = (index) => ({ type: 0, term: 1, index, data: b(String(index)) });
    let wal;
    const write = fs.writeSync, sync = fs.fsyncSync;
    try {
      wal = new EtcdWal(directory, identity);
      wal.save(hard, 1, [entry(1)]);
      const fd = wal.fd;
      let writes = 0;
      const full = () => Object.assign(new Error("disk full"), { code: "ENOSPC" });
      if (fault === "write") {
        fs.writeSync = function (target, data, offset, length, position) {
          if (target !== fd) return write.apply(this, arguments);
          if (writes++ === 0) return write(target, data, offset, Math.min(5, length), position);
          throw full();
        };
      } else {
        fs.fsyncSync = function (target) { if (target === fd) throw full(); return sync(target); };
      }
      syncBuiltinESMExports();
      assert.throws(() => wal.save({ ...hard, commitIndex: 2 }, 2, [entry(2)]), /disk full/);
      fs.writeSync = write;
      fs.fsyncSync = sync;
      syncBuiltinESMExports();
      assert.throws(() => wal.save(hard), /unavailable/);
      wal.close();
      wal = new EtcdWal(directory, identity);
      assert.equal(wal.records[0].index, 1);
      wal.save({ ...hard, commitIndex: 3 }, 3, [entry(3)]);
      wal.close();
      wal = new EtcdWal(directory, identity);
      assert.equal(wal.hard.commitIndex, 3);
      assert.equal(wal.records.at(-1).index, 3);
    } finally {
      fs.writeSync = write;
      fs.fsyncSync = sync;
      syncBuiltinESMExports();
      wal?.close();
      fs.rmSync(directory, { recursive: true, force: true });
    }
  }
});

test("a storage failure stops the member and permits a clean restart", { timeout: 20000 }, async () => {
  const instance = await native({ heartbeatMs: 30, electionMinMs: 150, electionMaxMs: 300 });
  let restarted;
  try {
    await instance.client.put("/before", "safe");
    const raft = instance.server.raft;
    let failures = 0;
    raft.onFatal(() => failures++);
    raft.storage.hardState = () => { throw Object.assign(new Error("disk full"), { code: "ENOSPC" }); };
    await assert.rejects(raft.execute({ kind: "apply", entry: {
      command: { kind: "put", request: { key: b("/uncertain"), value: b("value") } },
    } }), /storage failure/);
    assert.equal(failures, 1);
    assert.equal(raft.isAvailable, false);
    await instance.server.close();
    restarted = createEtcdServer({ dataDir: join(instance.directory, "data"), listenClientUrls: [instance.endpoint],
      listenPeerUrl: instance.peer, heartbeatMs: 30, electionMinMs: 150, electionMaxMs: 300 });
    await restarted.start();
    await restarted.waitForReady();
    assert.equal((await instance.client.get("/before")).toString(), "safe");
  } finally { await restarted?.close(); await instance.close(); }
});

test("a failed backend checkpoint stops the member and replays its WAL", { timeout: 20000 }, async () => {
  const instance = await native({ heartbeatMs: 30, electionMinMs: 150, electionMaxMs: 300,
    backendBatchIntervalMs: 50, backendBatchLimit: 10000 });
  let restarted;
  try {
    const raft = instance.server.raft;
    const failure = new Promise((resolve) => raft.onFatal(resolve));
    raft.storage.checkpoint = () => { throw new Error("checkpoint failed"); };
    await raft.execute({ kind: "apply", entry: {
      command: { kind: "put", request: { key: b("/checkpoint"), value: b("durable") } },
    } });
    assert.match((await failure).message, /checkpoint failed/);
    assert.equal(raft.isAvailable, false);
    await instance.server.close();
    restarted = createEtcdServer({ dataDir: join(instance.directory, "data"), listenClientUrls: [instance.endpoint],
      listenPeerUrl: instance.peer, heartbeatMs: 30, electionMinMs: 150, electionMaxMs: 300 });
    await restarted.start();
    await restarted.waitForReady();
    assert.equal((await instance.client.get("/checkpoint")).toString(), "durable");
  } finally { await restarted?.close(); await instance.close(); }
});

test("expired simple tokens are removed without another request", async () => {
  const auth = new AuthStore();
  auth.apply({ kind: "userAdd", name: "root", password: "hash", noPassword: false });
  auth.apply({ kind: "userGrantRole", user: "root", role: "root" });
  auth.apply({ kind: "enable" });
  const tokens = new SimpleTokenStore(20);
  try {
    tokens.assign("root", tokens.prefix(), 1, auth);
    assert.equal(tokens.tokens.size, 1);
    await delay(80);
    assert.equal(tokens.tokens.size, 0);
  } finally { tokens.clear(); }
});

test("keepalive accepts ongoing response data and rejects idle ping floods", () => {
  const listener = new EventEmitter();
  enforceKeepalive({ http2Servers: new Map([[listener, {}]]) }, 1000, true);
  const session = new EventEmitter();
  session.socket = { bytesWritten: 0 };
  let goaways = 0;
  session.goaway = () => goaways++;
  session.destroy = () => {};
  listener.emit("session", session);
  const stream = new EventEmitter();
  Object.assign(stream, { session, respond() {}, write() {}, end() {} });
  listener.emit("stream", stream, { "content-type": "application/grpc" });
  for (let i = 0; i < 8; i++) {
    session.socket.bytesWritten += 1024;
    session.emit("ping");
  }
  assert.equal(goaways, 0);
  for (let i = 0; i < 3; i++) {
    session.socket.bytesWritten += 17;
    session.emit("ping");
  }
  assert.equal(goaways, 1);
  stream.emit("close");
});

test("reads fail over from a hung endpoint without retrying uncertain writes", { timeout: 15000 }, async () => {
  const instance = await native({ heartbeatMs: 30, electionMinMs: 150, electionMaxMs: 300 });
  const hung = new grpc.Server();
  const slow = new grpc.Server();
  const kv = services().KV;
  let puts = 0, ranges = 0;
  hung.addService({ Range: kv.Range, Put: kv.Put }, { Range: () => { ranges++; }, Put: () => { puts++; } });
  slow.addService({ Range: kv.Range }, { Range: (_call, callback) => {
    setTimeout(() => callback(null, { kvs: [{ key: b("/slow"), value: b("value") }] }), 350);
  } });
  const port = await new Promise((resolve, reject) => hung.bindAsync("127.0.0.1:0",
    grpc.ServerCredentials.createInsecure(), (error, value) => error ? reject(error) : resolve(value)));
  const slowPort = await new Promise((resolve, reject) => slow.bindAsync("127.0.0.1:0",
    grpc.ServerCredentials.createInsecure(), (error, value) => error ? reject(error) : resolve(value)));
  const clients = [];
  try {
    await instance.client.put("/known", "value");
    const client = new EtcdClient({ endpoints: [url(port), instance.endpoint], timeoutMs: 1500, connectTimeoutMs: 400 });
    clients.push(client);
    assert.equal((await client.get("/known")).toString(), "value");
    assert.equal(ranges, 1);
    const writer = new EtcdClient({ endpoints: [url(port), instance.endpoint], timeoutMs: 250, connectTimeoutMs: 200 });
    clients.push(writer);
    await assert.rejects(writer.put("/uncertain", "value"), (error) => error.status === 4);
    assert.equal(puts, 1);
    assert.equal(await instance.client.get("/uncertain"), undefined);
    const delayed = new EtcdClient({ endpoints: [url(port), url(slowPort)], timeoutMs: 1200, connectTimeoutMs: 150 });
    clients.push(delayed);
    assert.equal((await delayed.get("/slow")).toString(), "value");
    const [unused] = await ports(1);
    const connecting = new EtcdClient({ endpoints: [url(unused), instance.endpoint], timeoutMs: 800, connectTimeoutMs: 1000 });
    clients.push(connecting);
    assert.equal((await connecting.get("/known")).toString(), "value");
  } finally {
    for (const client of clients) client.close();
    hung.forceShutdown(); slow.forceShutdown(); await instance.close();
  }
});

test("a session signals loss when renewals cannot reach a server", { timeout: 5000 }, async () => {
  let rotations = 0;
  const client = {
    grantLease: async () => ({ id: "1", ttl: "1", keepAlive: async () => {} }),
    transport: { isClosed: false, rotate: () => rotations++ },
    keepAliveOnce: async () => { throw new Error("unavailable"); },
  };
  const { Lease } = await import("../dist/index.js");
  client.grantLease = async () => new Lease(client, "1", "1");
  const session = await Session.create(client, 1);
  await Promise.race([
    new Promise((resolve) => session.signal.addEventListener("abort", resolve, { once: true })),
    delay(3000).then(() => { throw new Error("Session did not expire"); }),
  ]);
  assert.ok(rotations > 0);
  assert.equal(session.signal.aborted, true);
});

test("established watches survive token expiry and still enforce revoked permissions", { timeout: 20000 }, async () => {
  const instance = await native({ heartbeatMs: 30, electionMinMs: 150, electionMaxMs: 300,
    authToken: { type: "simple", ttlSeconds: 2 }, bcryptCost: 4 });
  const root = new EtcdClient({ endpoints: [instance.endpoint], username: "root", password: "root-password" });
  let watch, user;
  try {
    const auth = instance.client.auth;
    await auth.addUser("root", "root-password");
    await auth.grantRole("root", "root");
    await auth.addUser("app", "app-password");
    await auth.addRole("reader");
    await auth.grantPermission("reader", { permType: "READ", key: b("/key") });
    await auth.grantRole("app", "reader");
    await auth.enable();
    const { token } = await instance.client.auth.authenticate("app", "app-password");
    user = new EtcdClient({ endpoints: [instance.endpoint], token });
    await assert.rejects(user.auth.changePassword("app", "new-password"), (error) => error.status === 7);
    watch = await user.bidiStream("Watch", "Watch", { timeoutMs: 10000 });
    const replies = watch[Symbol.asyncIterator]();
    watch.write({ create_request: { key: b("/key") } });
    assert.equal((await replies.next()).value.created, true);
    await delay(2200);
    await assert.rejects(user.get("/key"), (error) => error.status === 16);
    await root.put("/key", "still watched");
    assert.equal((await replies.next()).value.events[0].kv.value.toString(), "still watched");
    await root.auth.revokePermission("reader", "/key");
    const cancelled = (await replies.next()).value;
    assert.equal(cancelled.canceled, true);
    assert.match(cancelled.cancel_reason, /permission denied/);
  } finally { watch?.cancel(); user?.close(); root.close(); await instance.close(); }
});

test("transaction validation checks all request shapes before nested write conflicts", () => {
  const duplicate = op.txn({ success: [op.put("x", "a"), op.put("x", "b")] });
  assert.throws(() => validateTxn({ success: [duplicate], failure: [op.put("", "bad")] }), /key is not provided/);
  assert.throws(() => validateTxn({ success: [duplicate] }), /duplicate key/);
  assert.throws(() => validateTxn({ success: [duplicate] }, 2), /too many operations/);
  assert.doesNotThrow(() => validateTxn({ success: [op.txn({
    success: [op.put("x", "a")], failure: [op.put("x", "b")],
  })] }));
});

test("sibling transactions cannot put and delete the same key in either order", async () => {
  const put = op.txn({ success: [op.put("/app/a", "new")] });
  const remove = op.txn({ success: [op.delete("/app/", { prefix: true })] });
  const instance = await native();
  try {
    const { client } = instance;
    const before = await client.put("/app/a", "original");
    for (const success of [[put, remove], [remove, put]]) {
      await assert.rejects(client.txn({ success }), { status: grpc.status.INVALID_ARGUMENT, message: /duplicate key/ });
    }
    const after = await client.range("/app/a");
    assert.equal(after.header.revision, before.header.revision);
    assert.equal(after.kvs[0].value.toString(), "original");
  } finally { await instance.close(); }

  const alternative = op.txn({ success: [put], failure: [remove] });
  assert.doesNotThrow(() => validateTxn({ success: [alternative] }));
  assert.doesNotThrow(() => validateTxn({ success: [put, op.txn({ success: [op.delete("/app/", { rangeEnd: "/app/a" })] })] }));
  assert.throws(() => validateTxn({ failure: [put, op.txn({ failure: [op.txn({ success: [op.delete("/app/a")] })] })] }), /duplicate key/);
  assert.throws(() => validateTxn({ success: [put, op.txn({ failure: [op.delete("/app/", { rangeEnd: b([0]) })] })] }), /duplicate key/);

  // Older members could already have committed put-then-delete. Replay must still advance the revision.
  const state = new EtcdState();
  state.apply({ command: { kind: "txn", request: { success: [put, remove] } } });
  assert.equal(state.mvcc.revision, 2n);
  assert.equal(state.mvcc.keyCount, 0);
});

test("bounded sorted pages agree with a full stable sort across batches, ties and revisions", () => {
  const store = new MvccStore();
  const key = (i) => b([0x80, i >> 8, i & 255]);
  for (let i = 0; i < 1031; i++) store.put({ key: key(i), value: b([i * 19 % 13]) });
  const revision = store.revision;
  for (let i = 0; i < 1031; i += 3) store.put({ key: key(i), value: b([i * 5 % 11]) });
  for (let i = 0; i < 1031; i += 17) store.delete({ key: key(i) });
  const base = { key: b([0x80]), range_end: b([0x81]) };
  for (const sort_target of ["CREATE", "VERSION", "MOD", "VALUE"]) {
    for (const sort_order of ["ASCEND", "DESCEND", "NONE"]) {
      for (const options of [{}, { revision }, { min_mod_revision: 1024, keys_only: true }, { max_create_revision: 609 }]) {
        const request = { ...base, sort_order, sort_target, ...options };
        const full = store.range(request);
        for (const limit of [2, 7, 64, 129, 513, 1031]) {
          const page = store.range({ ...request, limit });
          const prefix = sort_order === "NONE" && !options.min_mod_revision && !options.max_create_revision;
          const end = prefix && store.range({ ...base, ...options, limit: limit + 2 }).kvs[limit + 1]?.key;
          const candidates = end ? store.range({ ...request, range_end: end }) : full;
          assert.deepEqual(page, { ...full, more: full.kvs.length > limit, kvs: candidates.kvs.slice(0, limit) });
        }
      }
    }
  }
  const result = store.txn({ success: [op.put(key(0), b([0])), op.delete(key(1)), op.put(key(2), b([0])),
    op.range(base.key, { prefix: true, limit: 2, sortTarget: "VALUE", sortOrder: "ASCEND" })] });
  assert.deepEqual(result.responses.at(-1).response_range.kvs.map((kv) => kv.key), [key(0), key(2)]);
});

test("small sorted ranges preserve ordering, revision filters and staged writes", () => {
  const store = new MvccStore();
  for (const key of ["d", "c", "a", "b"]) store.put({ key: b(key), value: b(key === "d" ? "0" : key) });
  const original = store.revision;
  store.put({ key: b("a"), value: b("z") });
  const all = { key: b("a"), range_end: b("z") };
  for (const sort_target of ["CREATE", "VERSION", "MOD", "VALUE"]) {
    for (const sort_order of ["ASCEND", "DESCEND", "NONE"]) {
      for (const options of [{}, { revision: original }, { min_create_revision: 5 }, { max_mod_revision: 1 }, { keys_only: true }]) {
        const request = { ...all, sort_order, sort_target, ...options };
        const page = store.range({ ...request, limit: 1 });
        const full = store.range(request);
        const candidates = sort_order === "NONE" && !options.min_create_revision && !options.max_mod_revision
          ? store.range({ ...request, range_end: b("c") }) : full;
        assert.deepEqual(page, { ...full, more: full.kvs.length > 1, kvs: candidates.kvs.slice(0, 1) });
      }
    }
  }
  const result = store.txn({ success: [op.delete("d"), op.put("e", "0"), op.put("a", "0"),
    op.range("a", { rangeEnd: "z", limit: 1, sortTarget: "VALUE", sortOrder: "ASCEND" }),
    op.range("a", { rangeEnd: "z", limit: 1, sortTarget: "CREATE", sortOrder: "DESCEND" }),
  ] });
  const pages = result.responses.slice(3).map((r) => r.response_range);
  assert.deepEqual(pages.map((r) => [r.kvs[0].key.toString(), r.more, r.count]), [["a", true, "4"], ["e", true, "4"]]);
});

test("EtcdError matches by class and code", () => {
  assert.equal(fromRoot, isEtcdError);
  const error = new EtcdError(5, "Unknown key");
  assert.equal(isEtcdError(error, "other"), false);
  assert.equal(isEtcdError(error, "other", "NOT_FOUND"), true);
  assert.ok(isEtcdError(error, "NOT_FOUND"));
  assert.ok(isEtcdError(error));
  assert.equal(isEtcdError({ code: "NOT_FOUND" }), false);
  assert.equal(isEtcdError(null), false);
});
