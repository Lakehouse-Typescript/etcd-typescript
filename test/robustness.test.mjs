import assert from "node:assert/strict";
import net from "node:net";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { EtcdClient } from "../dist/index.js";
import { native, retry } from "./support.mjs";

/** Passes bytes on to a member. It can delay the answers, or stop to answer while the connections stay open. */
async function proxy(endpoint) {
  const { hostname, port } = new URL(endpoint), sockets = new Set(), state = { delayMs: 0, hung: false };
  const server = net.createServer((client) => {
    const upstream = net.connect(Number(port), hostname);
    for (const socket of [client, upstream]) { sockets.add(socket); socket.on("error", () => {}); socket.on("close", () => { client.destroy(); upstream.destroy(); }); }
    client.on("data", (data) => { if (!state.hung) upstream.write(data); });
    upstream.on("data", (data) => {
      if (state.hung) return;
      if (state.delayMs) setTimeout(() => client.write(data), state.delayMs); else client.write(data);
    });
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  return { state, endpoint: `http://127.0.0.1:${server.address().port}`, close() { server.close(); for (const socket of sockets) socket.destroy(); } };
}

async function withMember(options, action) {
  const member = await native(options);
  try { await action(member); } finally { await member.close(); }
}

async function enableAuth(client) {
  await client.auth.addUser("root", "password");
  await client.auth.grantRole("root", "root");
  await client.auth.enable();
}

const jwt = (ttlMs) => ({ bcryptCost: 4, authToken: { type: "jwt", signMethod: "HS256", privateKey: Buffer.from("k".repeat(40)), ttlMs } });

test("the gateway reads adjacent and fragmented keepalives with nested JSON", { timeout: 30000 }, () => withMember({}, async ({ client, endpoint }) => {
  await client.grantLease(60, "101");
  await client.grantLease(60, "102");
  const first = JSON.stringify({ ID: "101", extra: [{ text: '東京"\\}[' }] });
  const bytes = Buffer.from(" \n" + first + '{"ID":"102"}\r\n');
  async function* fragments() { for (const byte of bytes) yield Uint8Array.of(byte); }
  const response = await fetch(endpoint + "/v3/lease/keepalive", { method: "POST", body: fragments(), duplex: "half" });
  const replies = (await response.text()).trim().split("\n").map((line) => JSON.parse(line));
  assert.deepEqual(replies.map(({ result }) => result.ID), ["101", "102"]);
  const invalid = await fetch(endpoint + "/v3/lease/keepalive", { method: "POST", body: '"not an object"' });
  assert.equal(invalid.status, 400);
  assert.match(await invalid.text(), /Invalid JSON request/);
}));

test("a damaged HTTP watch request ends only its own connection", { timeout: 30000 }, () => withMember({}, async ({ client, endpoint }) => {
  const create = JSON.stringify({ create_request: { key: "AA==", range_end: "AA==" } });
  const response = await fetch(endpoint + "/v3/watch", { method: "POST", body: create.repeat(100) + "]" });
  assert.match(await response.text(), /Invalid JSON request/);
  await client.put("after", "alive");
  assert.equal(await client.get("after", { as: "text" }), "alive");
}));

test("a watch catches up with a history that is larger than any buffer", { timeout: 60000 }, () => withMember({}, async ({ client }) => {
  const value = Buffer.alloc(100_000, 1), start = BigInt((await client.put("first", "")).header.revision) + 1n;
  for (let i = 0; i < 600; i += 20) await Promise.all(Array.from({ length: 20 }, () => client.put("history", value)));
  let next = start;
  for await (const { events } of client.watch("history", { startRevision: start, timeoutMs: 30000 })) {
    for (const { kv } of events) assert.equal(kv.mod_revision, String(next++));
    if (next === start + 600n) break;
  }
  assert.equal(next, start + 600n);
}));

test("a slow reader gets every event, and a progress report only after them", { timeout: 60000 }, () => withMember({}, async ({ client, server }) => {
  const stream = await client.bidiStream("Watch", "Watch");
  const seen = new Map(), reports = [];
  let created = 0, last = 0;
  stream.on("error", () => {});
  stream.on("data", (message) => {
    if (message.created) created++;
    else if (message.events?.length) {
      seen.set(message.watch_id, (seen.get(message.watch_id) ?? 0) + message.events.length);
      last = Math.max(last, Number(message.events.at(-1).kv.mod_revision));
    } else reports.push([Number(message.header.revision), [...seen.values()].reduce((sum, n) => sum + n, 0)]);
  });
  const watches = 3000, puts = 5;
  for (let i = 0; i < watches; i++) stream.write({ create_request: { key: Buffer.from("shared") } });
  await retry(async () => assert.equal(created, watches));
  stream.pause();
  for (let i = 0; i < puts; i++) await client.put("shared", Buffer.alloc(1000));
  stream.write({ progress_request: {} });
  await delay(300);
  assert.ok(server.raft.state.mvcc.revision >= 6n);
  stream.resume();
  await retry(async () => assert.equal(reports.length, 1));
  assert.deepEqual(reports, [[last, watches * puts]]);
  assert.ok([...seen.values()].every((count) => count === puts));
  stream.cancel();
}));

test("calls, streams and sessions go on when their token expires", { timeout: 60000 }, () => withMember(jwt(1500), async ({ client, endpoint }) => {
  await enableAuth(client);
  const user = new EtcdClient({ endpoints: [endpoint], username: "root", password: "password" });
  try {
    const session = await user.session(3), mutex = user.mutex("lock", session);
    await mutex.lock();
    await delay(2000);
    const results = await Promise.allSettled(Array.from({ length: 20 }, () => user.put("key", "value")));
    assert.deepEqual(results.filter(({ status }) => status === "rejected"), []);
    await delay(2000);
    let bytes = 0;
    for await (const { blob } of user.maintenance.snapshot()) bytes += blob.length;
    assert.ok(bytes > 0);
    await delay(2000);
    assert.notEqual(await user.keepAliveOnce(session.lease.id), "0");
    assert.equal(mutex.held, true);
    await session.close();
    await session.close();
  } finally { user.close(); }
}));

test("a caller that gives up does not end the sign-in of the others", { timeout: 30000 }, () => withMember(jwt(60000), async ({ client, endpoint }) => {
  await enableAuth(client);
  const slow = await proxy(endpoint);
  slow.state.delayMs = 50;
  const user = new EtcdClient({ endpoints: [slow.endpoint], username: "root", password: "password" });
  try {
    await user.maintenance.status().catch(() => {});
    user.transport.token = undefined;
    const controller = new AbortController();
    const calls = [user.get("a", { signal: controller.signal }), user.get("a", { timeoutMs: 30 }), user.get("a"), user.get("a")];
    setTimeout(() => controller.abort(), 20);
    const results = await Promise.allSettled(calls);
    assert.deepEqual(results.map(({ status, reason }) => reason?.code ?? status), ["CANCELLED", "DEADLINE_EXCEEDED", "fulfilled", "fulfilled"]);
  } finally { user.close(); slow.close(); }
}));

test("a failed lock call neither loses a lock that is held nor leaves one behind", { timeout: 60000 }, () => withMember({}, async ({ client, endpoint }) => {
  const slow = await proxy(endpoint), user = new EtcdClient({ endpoints: [slow.endpoint] });
  const keys = async () => (await client.getPrefix("lock/")).kvs.length;
  try {
    const session = await user.session(30), mutex = user.mutex("lock", session);
    await mutex.lock();
    slow.state.delayMs = 40;
    for (const timeoutMs of [20, 60, 100]) await assert.rejects(mutex.lock({ timeoutMs }), { code: "DEADLINE_EXCEEDED" });
    assert.equal(mutex.held, true);
    assert.equal(await keys(), 1);
    // Two objects of one session share the lock until both released it.
    const same = user.mutex("lock", session);
    await same.lock();
    await mutex.unlock();
    assert.deepEqual([mutex.held, same.held, await keys()], [false, true, 1]);
    await same.unlock();
    assert.equal(await keys(), 0);
    await assert.rejects(mutex.lock({ timeoutMs: 20 }), { code: "DEADLINE_EXCEEDED" });
    await retry(async () => assert.equal(await keys(), 0), 5000);
    const other = await client.session(30);
    assert.equal(await client.mutex("lock", other).tryLock(), true);
    await other.close();
    await session.close();
  } finally { user.close(); slow.close(); }
}));

test("writes leave an endpoint that stopped answering", { timeout: 30000 }, () => withMember({}, async ({ client, endpoint }) => {
  const stuck = await proxy(endpoint), user = new EtcdClient({ endpoints: [stuck.endpoint, endpoint], timeoutMs: 500 });
  try {
    await user.put("key", "1");
    stuck.state.hung = true;
    await assert.rejects(user.put("key", "2"), { code: "DEADLINE_EXCEEDED" });
    await user.put("key", "3");
    assert.equal(await client.get("key", { as: "text" }), "3");
  } finally { user.close(); stuck.close(); }
}));

test("a lease can be renewed again after a stop", { timeout: 30000 }, () => withMember({}, async ({ client }) => {
  const lease = await client.grantLease(2);
  const first = lease.keepAlive();
  await delay(100);
  lease.stop();
  const second = lease.keepAlive();
  await first;
  await delay(3500);
  assert.ok(Number((await client.leaseTimeToLive(lease.id)).TTL) > 0);
  await lease.revoke();
  await second;
}));

test("formats work with previous values, keys alone, and wrong options", { timeout: 30000 }, () => withMember({}, async ({ client }) => {
  const { header } = await client.put("json", "not json");
  await client.put("json", "1");
  await client.put("json", "2");
  let next = BigInt(header.revision), errors = 0;
  const values = [];
  while (!values.length) {
    try {
      for await (const { events } of client.watch("json", { startRevision: next, previous: true, as: "json", timeoutMs: 5000 })) {
        values.push(...events.map(({ kv }) => kv.value));
        if (values.length) break;
      }
    } catch (error) {
      assert.equal(error.code, "INVALID_JSON");
      assert.ok(++errors <= 2);
      next = BigInt(error.revision) + 1n;
    }
  }
  assert.deepEqual([errors, values], [2, [2]]);
  const { kvs } = await client.range("json", { keysOnly: true, as: "json" });
  assert.deepEqual([kvs[0].key, kvs[0].value], ["json", undefined]);
  await assert.rejects(client.range("json", { sortOrder: "SIDEWAYS" }), { code: "INVALID_ARGUMENT" });
}));

test("byte decoders read exact checkpoints and previous watch values", { timeout: 30000 }, () => withMember({}, async ({ client }) => {
  const key = "/cursor/events";
  const checkpoint = (value) => {
    const data = Buffer.alloc(10, 0xff);
    data.writeBigUInt64BE(value, 1);
    return data.subarray(1, 9);
  };
  const first = 9007199254740993n, second = 18446744073709551615n;
  const as = { async decode(bytes) { return bytes.readBigUInt64BE(); } };
  await client.put(key, checkpoint(first));
  assert.equal(await client.get(key, { as }), first);
  assert.equal(await client.get("/missing", { as }), undefined);
  const { header } = await client.put(key, checkpoint(second));
  assert.equal((await client.getPrefix("/cursor/", { as })).kvs[0].value, second);
  const { kvs } = await client.range(key, { as, keysOnly: true });
  assert.deepEqual([kvs[0].key, kvs[0].value], [key, undefined]);
  await client.delete(key);
  const seen = [];
  for await (const { events } of client.watch(key, { as, previous: true, startRevision: header.revision, timeoutMs: 5000 })) {
    for (const event of events) seen.push([event.type, event.kv.value, event.prev_kv.value]);
    if (seen.length >= 2) break;
  }
  assert.deepEqual(seen, [["PUT", second, first], ["DELETE", undefined, second]]);

  await client.put(key, String(first));
  assert.equal(await client.get(key, { as: { decode: (bytes) => BigInt(bytes.toString()) } }), first);
  const schema = { "~standard": { version: 1, vendor: "test", validate: (n) => ({ value: typeof n }) },
    decode() { throw new Error("expected schema validation"); } };
  assert.equal(await client.get(key, { as: schema }), "number");
  await assert.rejects(client.get(key, { as: { decode: true } }), TypeError);
  const invalid = await client.put(key, "malformed-checkpoint");
  const failure = { async decode(bytes) { throw new Error(bytes.toString()); } };
  await assert.rejects(client.get(key, { as: failure }), (error) => {
    assert.equal(error.code, "INVALID_VALUE");
    assert.equal(error.key, key);
    assert.equal(error.revision, invalid.header.revision);
    assert.doesNotMatch(error.message, /malformed-checkpoint/);
    return true;
  });
  const update = await client.put(key, checkpoint(second));
  const watch = client.watch(key, { as: { decode: (bytes) => BigInt(bytes.toString()) },
    startRevision: update.header.revision, previous: true, timeoutMs: 5000 });
  await assert.rejects(watch.next(), { code: "INVALID_VALUE", key, revision: update.header.revision });
}));

test("the gateway names enum values, and a silent connection does not delay the end", { timeout: 30000 }, async () => {
  const member = await native();
  try {
    await member.client.auth.addRole("reader");
    await member.client.auth.grantPermission("reader", { permType: "READWRITE", key: Buffer.from("a"), range_end: Buffer.from("b") });
    const response = await fetch(member.endpoint + "/v3/auth/role/get", { method: "POST", body: JSON.stringify({ role: "reader" }) });
    assert.equal((await response.json()).perm[0].permType, "READWRITE");
    const { hostname, port } = new URL(member.endpoint), silent = net.connect(Number(port), hostname);
    await new Promise((resolve) => silent.once("connect", resolve));
    await delay(50);
    const started = performance.now();
    await member.server.close();
    assert.ok(performance.now() - started < 3000);
    silent.destroy();
  } finally { await member.close(); }
});
