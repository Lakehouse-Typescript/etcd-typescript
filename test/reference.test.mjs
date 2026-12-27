import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import * as grpc from "@grpc/grpc-js";
import { EtcdClient, compare, op } from "../dist/index.js";
import { healthService, method } from "../dist/protocol/schema.js";
import { createEtcdServer, restoreSnapshot } from "../dist/server/index.js";
import { identityFor } from "../dist/server/config.js";
import { hashBackend, native, normalize, outcome, pair, ports, reference, retry, url } from "./support.mjs";

if (!process.env.ETCD_REFERENCE_BINARY) throw new Error("Set ETCD_REFERENCE_BINARY to the etcd v3.7.0 server binary");

test("bootstrap IDs match upstream", async () => {
  const upstream = await reference();
  try {
    const identity = identityFor({ name: "reference", listenPeerUrl: upstream.peer, clusterToken: upstream.token });
    const members = await upstream.client.cluster.list();
    assert.equal(identity.memberId, members.members[0].ID);
    assert.equal(identity.clusterId, members.header.cluster_id);
  } finally { await upstream.close(); }
});

test("membership validation and repeated updates match upstream", () => pair(async (a, b, local, official) => {
  const [first, second] = (await ports(2)).map(url);
  const members = await Promise.all([a, b].map(async (client) => (await client.cluster.list()).members[0]));
  const compare = async (calls) => {
    const [actual, expected] = await Promise.all(calls.map((call) => outcome(call)));
    if ("code" in expected) assert.deepEqual(actual, expected);
    else assert.ok("value" in actual, JSON.stringify(actual));
  };
  await compare([a, b].map((client) => () => client.rpc("Cluster", "MemberAdd", { peerURLs: [] })));
  await compare([a, b].map((client) => () => client.cluster.add(["invalid"], true)));
  await compare([a, b].map((client, i) => () => client.cluster.add([[local, official][i].peer], true)));
  await compare([a, b].map((client) => () => client.cluster.remove("123")));
  await compare([a, b].map((client, i) => () => client.cluster.remove(members[i].ID)));
  await compare([a, b].map((client) => () => client.cluster.promote("123")));
  await compare([a, b].map((client, i) => () => client.cluster.promote(members[i].ID)));
  await compare([a, b].map((client, i) => () => client.cluster.update(members[i].ID, [[local, official][i].peer])));
  const learners = await Promise.all([a, b].map((client) => client.cluster.add([first], true)));
  await compare([a, b].map((client) => () => client.cluster.add([second], true)));
  await compare([a, b].map((client, i) => () => client.cluster.update(learners[i].member.ID, [[local, official][i].peer])));
  await compare([a, b].map((client, i) => () => client.cluster.promote(learners[i].member.ID)));
  await compare([a, b].map((client, i) => () => client.cluster.update(learners[i].member.ID, [first])));
  await compare([a, b].map((client, i) => () => client.cluster.remove(learners[i].member.ID)));
  for (const client of [a, b]) {
    await client.put("/membership/after", "ok");
    assert.equal((await client.get("/membership/after")).toString(), "ok");
  }
}));

test("gRPC health checks and watches match upstream", () => pair(async (_a, _b, local, official) => {
  const definitions = healthService();
  const check = async (endpoint, method, request) => {
    const client = new grpc.Client(new URL(endpoint).host, grpc.credentials.createInsecure());
    const definition = definitions[method];
    try {
      return await new Promise((resolve, reject) => client.makeUnaryRequest(definition.path,
        definition.requestSerialize, definition.responseDeserialize, request,
        { deadline: Date.now() + 4000 }, (error, response) => error ? reject(error) : resolve(response)));
    } finally { client.close(); }
  };
  const watch = async (endpoint, service) => {
    const client = new grpc.Client(new URL(endpoint).host, grpc.credentials.createInsecure());
    const definition = definitions.Watch;
    const call = client.makeServerStreamRequest(definition.path, definition.requestSerialize,
      definition.responseDeserialize, { service }, { deadline: Date.now() + 4000 });
    try {
      return await new Promise((resolve, reject) => {
        call.once("data", resolve);
        call.once("error", reject);
      });
    } finally { call.cancel(); client.close(); }
  };
  for (const method of ["Check", "List"]) {
    assert.deepEqual(await check(local.endpoint, method, {}), await check(official.endpoint, method, {}));
  }
  for (const endpoint of [local.endpoint, official.endpoint]) {
    await assert.rejects(check(endpoint, "Check", { service: "missing" }), { code: grpc.status.NOT_FOUND });
  }
  for (const service of ["", "missing"]) {
    assert.deepEqual(await watch(local.endpoint, service), await watch(official.endpoint, service));
  }
}));

async function same(a, b, action) {
  const [actual, expected] = await Promise.all([outcome(() => action(a)), outcome(() => action(b))]);
  if ("code" in expected) {
    assert.equal(actual.code, expected.code, JSON.stringify({ actual, expected }));
  } else {
    assert.deepEqual(actual, expected);
  }
}

test("downgrade validation and cancellation match upstream", () => pair(async (a, b) => {
  const downgrade = (action, version = "") => (c) => c.rpc("Maintenance", "Downgrade", { action, version });
  await same(a, b, downgrade("VALIDATE", "bad"));
  await same(a, b, downgrade("VALIDATE", "3.7"));
  await same(a, b, downgrade("VALIDATE", "3.6"));
  await same(a, b, downgrade("ENABLE", "3.6.0"));
  await same(a, b, downgrade("VALIDATE", "3.6"));
  const [local, upstream] = await Promise.all([a.maintenance.status(), b.maintenance.status()]);
  assert.deepEqual(local.downgradeInfo, upstream.downgradeInfo);
  await same(a, b, downgrade("CANCEL"));
  await same(a, b, downgrade("CANCEL"));
}));

test("backend hashes match each server's snapshot", () => pair(async (a, b) => {
  for (const client of [a, b]) {
    await client.put("/hash", "value");
    const chunks = [];
    for await (const chunk of client.maintenance.snapshot()) chunks.push(chunk.blob);
    const result = await client.rpc("Maintenance", "Hash", {});
    assert.equal(hashBackend(Buffer.concat(chunks)), result.hash);
  }
}));

test("put, range, historical reads and delete", () => pair(async (a, b) => {
  await same(a, b, (c) => c.put("/a", "one", { prev_kv: true }));
  await same(a, b, (c) => c.put("/a", "two", { prev_kv: true }));
  await same(a, b, (c) => c.put("/b", "three"));
  await same(a, b, (c) => c.range({ key: Buffer.from("/a"), revision: "2" }));
  await same(a, b, (c) => c.getPrefix("/"));
  await same(a, b, (c) => c.deletePrefix("/", true));
  await same(a, b, (c) => c.getPrefix("/"));
}));

test("default request limits match upstream", () => pair(async (a, b) => {
  for (const client of [a, b]) {
    await client.put("/large", Buffer.alloc(1024 * 1024, 1));
    await assert.rejects(client.put("/large", Buffer.alloc(1_572_864, 2)), {
      status: 3, message: "etcdserver: request is too large",
    });
    await assert.rejects(client.put("/large", Buffer.alloc(3 * 1024 * 1024)), { status: 8 });
    assert.equal((await client.get("/large")).length, 1024 * 1024);
  }
}));

test("backend quota alarms cap writes and can be disarmed", () => pair(async (a, b) => {
  for (const client of [a, b]) {
    assert.equal((await client.maintenance.status()).dbSizeQuota, "1048576");
    await client.put("/quota", "small");
    await assert.rejects(client.put("/large", Buffer.alloc(1024 * 1024)), {
      status: grpc.status.RESOURCE_EXHAUSTED, message: "etcdserver: mvcc: database space exceeded",
    });
    const { alarms } = await client.maintenance.alarms();
    assert.equal(alarms.length, 1);
    assert.equal(alarms[0].alarm, "NOSPACE");
    assert.deepEqual((await client.maintenance.status()).errors, [`memberID:${alarms[0].memberID}  alarm:NOSPACE`]);
    await assert.rejects(client.put("/quota", "blocked"), { status: grpc.status.RESOURCE_EXHAUSTED });
    assert.equal((await client.get("/quota")).toString(), "small");
    await client.delete("/quota");
    await client.maintenance.defragment();
    await client.maintenance.alarm("DEACTIVATE", alarms[0].memberID, "NOSPACE");
    await client.put("/quota", "resumed");
    assert.equal((await client.get("/quota")).toString(), "resumed");
  }
}, { quotaBackendBytes: 1048576 }, { quotaBackendBytes: 1048576 }));

test("election writes respect the backend quota", () => pair(async (a, b) => {
  for (const client of [a, b]) {
    await client.grantLease(60, "1234");
    const result = await outcome(() => client.rpc("Election", "Campaign", {
      name: Buffer.from("/quota-election"), lease: "1234", value: Buffer.alloc(1048576),
    }));
    assert.equal(result.code, grpc.status.UNKNOWN, JSON.stringify(result));
    assert.equal(result.message, "etcdserver: mvcc: database space exceeded");
    assert.equal((await client.maintenance.alarms()).alarms[0].alarm, "NOSPACE");
  }
}, { quotaBackendBytes: 1048576 }, { quotaBackendBytes: 1048576 }));

test("linearizable reads do not append Raft entries", () => pair(async (a, b) => {
  for (const client of [a, b]) {
    await client.put("/read-index", "value");
    let before = await client.maintenance.status();
    for (let attempt = 0; attempt < 20; attempt++) {
      await new Promise((resolve) => setTimeout(resolve, 100));
      const next = await client.maintenance.status();
      if (next.raftIndex === before.raftIndex) break;
      before = next;
    }
    const read = { request_range: { key: Buffer.from("/read-index") } };
    for (let i = 0; i < 10; i++) {
      assert.equal((await client.get("/read-index")).toString(), "value");
      assert.equal((await client.rpc("KV", "Txn", { success: [read] })).succeeded, true);
    }
    assert.equal((await client.maintenance.status()).raftIndex, before.raftIndex);
  }
}));

test("range ordering, filters, counts and limits", () => pair(async (a, b) => {
  for (const [key, value] of [["/c", "a"], ["/a", "z"], ["/b", "m"]]) {
    await same(a, b, (c) => c.put(key, value));
  }
  const requests = [
    { sort_target: "VALUE", sort_order: "ASCEND", limit: "2" },
    { sort_target: "CREATE", sort_order: "DESCEND", limit: "2" },
    { sort_target: "VALUE", sort_order: "NONE" },
    { min_mod_revision: "3", max_mod_revision: "4", limit: "1" },
    { min_create_revision: "3", count_only: true },
    { max_mod_revision: "-1" },
    { min_create_revision: "-1", max_create_revision: "3" },
    { keys_only: true, limit: "2" },
  ];
  for (const request of requests) await same(a, b, (c) => c.getPrefix("/", request));

  const revision = (await a.range("/a")).header.revision;
  for (const client of [a, b]) {
    await client.delete("/b");
    await client.put("/c", "changed");
    await client.put("/d", "new");
  }
  for (const request of [
    { sort_order: "ASCEND", limit: "2" },
    { sort_order: "DESCEND", limit: "1", max_mod_revision: "3" },
    { keys_only: true, min_create_revision: "3", limit: "2" },
    { count_only: true, max_mod_revision: "3", limit: "1" },
  ]) await same(a, b, (c) => c.getPrefix("/", { ...request, revision }));
}));

test("range streams match upstream chunk boundaries and final counts", () => pair(async (a, b) => {
  const key = Buffer.from("/chunks/"), end = Buffer.from("/chunks0");
  for (const client of [a, b]) {
    const writes = Array.from({ length: 25 }, (_, i) => op.put("/chunks/" + String(i).padStart(2, "0"), "value" + i));
    await client.transaction().then(...writes).commit();
    await client.put("/chunks/after", "new");
  }
  const collect = async (client, options) => {
    const chunks = [];
    for await (const chunk of client.rangeStream({ key, range_end: end, ...options })) chunks.push(normalize(chunk));
    return chunks;
  };
  for (const options of [{}, { limit: "5" }, { limit: "10" }, { limit: "15" }, { limit: "100" },
    { count_only: true }, { keys_only: true }, { revision: "2" }]) {
    const actual = await collect(a, options), expected = await collect(b, options);
    assert.deepEqual(actual, expected, JSON.stringify(options));
  }
  for (const options of [{ sort_order: "DESCEND" }, { min_mod_revision: "2" }]) {
    for (const client of [a, b]) await assert.rejects(collect(client, options), { status: grpc.status.UNIMPLEMENTED });
  }
}));

test("mixed key-value operations match the release", { timeout: 90000 }, () => pair(async (a, b) => {
  let seed = 0x4e544344;
  const pick = (n) => { seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0; return (seed >>> 8) % n; };
  const key = (i) => Buffer.from("/model/" + i), end = Buffer.from("/model/9");
  for (let i = 0; i < 6; i++) await same(a, b, (c) => c.put(key(i), "initial" + i));
  for (let step = 0; step < 80; step++) {
    const index = pick(8), value = Buffer.from("value" + pick(10)), action = pick(5);
    try {
      if (action === 0) await same(a, b, (c) => c.put(key(index), value, { prev_kv: true }));
      else if (action === 1) await same(a, b, (c) => c.delete(key(index), true));
      else if (action === 2) {
        const sort_target = ["KEY", "VALUE", "VERSION", "CREATE", "MOD"][pick(5)];
        const sort_order = ["NONE", "ASCEND", "DESCEND"][pick(3)];
        const limit = String(pick(5));
        await same(a, b, (c) => c.range({ key: key(0), range_end: end, sort_target, sort_order, limit }));
      } else if (action === 3) {
        const request = { compare: [{ key: key(index), target: "VERSION", result: "GREATER", version: "0" }],
          success: [{ request_put: { key: key(index), value, prev_kv: true } }],
          failure: [{ request_put: { key: key(index), value: Buffer.from("created") } }] };
        await same(a, b, (c) => c.rpc("KV", "Txn", request));
      } else {
        const request = { compare: [{ key: key(index), target: "CREATE", result: "EQUAL", create_revision: "0" }],
          success: [{ request_txn: { success: [{ request_put: { key: key(index), value } }] } }],
          failure: [{ request_range: { key: key(index) } }] };
        await same(a, b, (c) => c.rpc("KV", "Txn", request));
      }
    } catch (error) { throw new Error(`Key-value comparison failed at step ${step}, operation ${action}`, { cause: error }); }
  }
}));

test("transaction branches, nested transactions and atomic errors", () => pair(async (a, b) => {
  await same(a, b, (c) => c.transaction().if(compare("/a", "CREATE", "EQUAL", "0"))
    .then(op.put("/a", "first"), op.range("/a")).else(op.range("/a")).commit());
  await same(a, b, (c) => c.transaction().if(compare("/a", "VALUE", "EQUAL", "wrong"))
    .then(op.put("/b", "bad")).else(op.txn({
      compare: [compare("/a", "VALUE", "EQUAL", "first")],
      success: [op.put("/b", "second"), op.range("/b")],
    })).commit());
  await same(a, b, (c) => c.transaction().then(op.put("/a", "x"), op.put("/a", "y")).commit());
  await same(a, b, (c) => c.getPrefix("/"));
}));

test("transaction pages and prefix comparisons match the release before and after writes", () => pair(async (a, b) => {
  const prefix = "/txn/", range = { prefix: true, limit: 2 };
  for (const client of [a, b]) {
    await client.transaction().then(...["a", "b", "c", "d"].map((k) => op.put(prefix + k, "old"))).commit();
  }
  const revision = (await a.range(prefix, range)).header.revision;
  await same(a, b, (c) => c.transaction().if(compare(prefix, "VALUE", "EQUAL", "old", { prefix: true }))
    .then(op.put("/txn/c", "changed"), op.delete("/txn/a"), op.put("/txn/b\0", "insert"),
      op.range(prefix, range), op.range(prefix, { ...range, sortOrder: "DESCEND" }),
      op.range(prefix, { ...range, revision }), op.range(prefix, { ...range, countOnly: true }),
      op.txn({ success: [op.range(prefix, { ...range, minModRevision: BigInt(revision) + 1n })] }))
    .commit());
  for (const key of [prefix, "/empty/"]) {
    for (const cmp of [compare(key, "VERSION", "EQUAL", 0, { prefix: true }), compare(key, "VALUE", "NOT_EQUAL", "changed", { prefix: true })]) {
      await same(a, b, (c) => c.transaction().if(cmp).then(op.range(prefix, range)).else(op.range("/txn/c")).commit());
    }
  }
}));

test("nested transaction alternatives can put and delete the same key", () => pair(async (a, b) => {
  const key = Buffer.from("/alternative");
  const nested = {
    compare: [{ key, target: "VERSION", result: "EQUAL", version: "0" }],
    success: [{ request_put: { key, value: Buffer.from("value") } }],
    failure: [{ request_delete_range: { key } }],
  };
  const request = { success: [{ request_txn: nested }] };
  await same(a, b, (c) => c.txn(request));
  await same(a, b, (c) => c.txn(request));
  await same(a, b, (c) => c.get(key));
}));

test("seeded transactions match the release across compaction", { timeout: 90000 }, () => pair(async (a, b) => {
  let seed = 0x6fe3211, current = 1n;
  const pick = (n) => { seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0; return (seed >>> 8) % n; };
  const key = () => Buffer.from("/fuzz/" + pick(6));
  const revision = () => [0n, -1n, -2n, -3n, current, current - 1n, current + 1n][pick(7)].toString();
  const operation = (depth = 0) => {
    switch (pick(depth < 1 ? 4 : 3)) {
      case 0: return { request_range: { key: key(), revision: revision() } };
      case 1: return { request_put: { key: key(), value: Buffer.from("v" + pick(10)),
        ...(pick(4) === 0 ? { ignore_value: true, value: Buffer.alloc(0) } : {}),
        ...(pick(6) === 0 ? { lease: "99999" } : {}) } };
      case 2: return { request_delete_range: { key: key(), prev_kv: Boolean(pick(2)) } };
      default: return { request_txn: { compare: [{ key: key(), target: "VERSION", result: "EQUAL", version: "0" }],
        success: [operation(depth + 1)], failure: [operation(depth + 1)] } };
    }
  };
  for (let i = 0; i < 180; i++) {
    const request = { compare: [{ key: key(), target: "VERSION", result: "EQUAL", version: String(pick(3)) }],
      success: Array.from({ length: 1 + pick(3) }, () => operation()), failure: Array.from({ length: pick(3) }, () => operation()) };
    const [actual, expected] = await Promise.all([a, b].map((c) => outcome(() => c.rpc("KV", "Txn", request))));
    assert.deepEqual(actual, expected, `transaction ${i}`);
    if (actual.value?.header?.revision) current = BigInt(actual.value.header.revision);
    if (i === 90 && current > 1n) await same(a, b, (c) => c.compact(current.toString(), true));
  }
}));

test("lease minimum follows the election timeout", { timeout: 45000 }, () => pair(async (a, b) => {
  for (const ttl of ["-1", "0", "1", "2", "3", "4"]) {
    await same(a, b, async (c) => {
      const lease = await c.grantLease(ttl, String(100 + Number(ttl)));
      return { id: lease.id, ttl: lease.ttl };
    });
  }
}, { heartbeatMs: 100, electionMinMs: 2000 }, { heartbeatMs: 100, electionMinMs: 2000 }));

test("leases and attached keys", () => pair(async (a, b) => {
  const grant = (c) => c.grantLease("30", "12345");
  await same(a, b, async (c) => { const lease = await grant(c); return { id: lease.id, ttl: lease.ttl }; });
  await same(a, b, (c) => c.put("/leased", "value", { lease: "12345" }));
  for (const sort_target of ["KEY", "VALUE", "MOD"]) {
    await same(a, b, (c) => c.range({ key: Buffer.from("/leased"), keys_only: true, sort_target }));
  }
  await same(a, b, (c) => c.listLeases());
  await same(a, b, async (c) => {
    const r = await c.leaseTimeToLive("12345", true);
    return { id: r.ID, keys: r.keys, granted: r.grantedTTL };
  });
  await same(a, b, (c) => c.keepAliveOnce("12345"));
  await same(a, b, (c) => c.revokeLease("12345"));
  await same(a, b, (c) => c.getPrefix("/"));
}));

test("typed clients fill in empty protobuf fields", () => pair(async (a, b) => {
  for (const action of [
    (c) => c.auth.status(), (c) => c.auth.listUsers(), (c) => c.auth.listRoles(),
    (c) => c.listLeases(), (c) => c.leaseTimeToLive("12345", true),
    (c) => c.maintenance.alarms(), (c) => c.maintenance.hash(),
  ]) await same(a, b, action);
  await same(a, b, (c) => c.auth.addUser("empty-user", "", true));
  await same(a, b, (c) => c.auth.addRole("empty-role"));
  await same(a, b, (c) => c.auth.getUser("empty-user"));
  await same(a, b, (c) => c.auth.getRole("empty-role"));
}));

test("compaction and invalid revisions", () => pair(async (a, b) => {
  for (const value of ["a", "b", "c"]) await same(a, b, (c) => c.put("/a", value));
  await same(a, b, (c) => c.compact("3"));
  await same(a, b, (c) => c.range({ key: Buffer.from("/a"), revision: "2" }));
  await same(a, b, (c) => c.range({ key: Buffer.from("/a"), revision: "3" }));
  await same(a, b, (c) => c.range({ key: Buffer.from("/a"), revision: "99" }));
  await same(a, b, (c) => c.get("/a"));
}));

test("transaction revisions and zero compaction match the release", () => pair(async (a, b) => {
  const key = Buffer.from("/revision");
  const read = (revision) => ({ request_range: { key, revision } });
  await same(a, b, (c) => c.put(key, "value"));
  for (const revision of ["-3", "-2", "-1", "0", "1", "2", "3"]) {
    await same(a, b, (c) => c.txn({ success: [read(revision)] }));
  }
  await same(a, b, (c) => c.txn({ success: [
    { request_put: { key: Buffer.from("/other"), value: Buffer.from("value") } },
    { request_txn: { success: [read("3")] } },
  ] }));
  await same(a, b, (c) => c.get("/other"));
  await same(a, b, (c) => c.compact("0", true));
  for (const revision of ["0", "2"]) {
    await same(a, b, (c) => c.rpc("Maintenance", "HashKV", { revision }));
  }
  for (const revision of ["-2", "-1", "0", "1", "2"]) {
    await same(a, b, (c) => c.txn({ success: [read(revision)] }));
  }
  await same(a, b, (c) => c.compact("0", true));
}));

test("periodic compaction retains recent revisions", () => pair(async (a, b) => {
  for (const client of [a, b]) {
    for (let i = 0; i < 5; i++) await client.put("/compact", String(i));
  }
  for (const client of [a, b]) {
    await retry(async () => {
      await assert.rejects(client.range({ key: Buffer.from("/compact"), revision: "2" }),
        { status: grpc.status.OUT_OF_RANGE, message: "etcdserver: mvcc: required revision has been compacted" });
    }, 5000);
    assert.equal((await client.get("/compact")).toString(), "4");
  }
}, { autoCompactionMode: "periodic", autoCompactionRetention: "200ms" },
{ autoCompactionMode: "periodic", autoCompactionRetention: "200ms" }));

test("invalid requests return matching gRPC codes", () => pair(async (a, b) => {
  const actions = [
    (c) => c.put("", "x"),
    (c) => c.range({ key: Buffer.alloc(0) }),
    (c) => c.delete(""),
    (c) => c.put("/missing", "", { ignore_value: true }),
    (c) => c.put("/missing", "x", { ignore_value: true }),
    (c) => c.put("/missing", "x", { lease: "999" }),
    (c) => c.grantLease("9000000001", "123"),
  ];
  for (const action of actions) await same(a, b, action);
}));

test("watch creation and cancellation control messages match upstream", () => pair(async (_a, _b, local, official) => {
  const exchange = async (endpoint) => {
    const client = new grpc.Client(new URL(endpoint).host, grpc.credentials.createInsecure());
    const definition = method("Watch", "Watch");
    const call = client.makeBidiStreamRequest(definition.path, definition.requestSerialize, definition.responseDeserialize,
      new grpc.Metadata(), { deadline: Date.now() + 5000 });
    call.on("error", () => {});
    const send = (request) => new Promise((resolve, reject) => {
      const onData = (response) => { call.off("error", onError); resolve({ watch_id: response.watch_id ?? "0",
        created: response.created ?? false, canceled: response.canceled ?? false, reason: response.cancel_reason ?? "" }); };
      const onError = (error) => { call.off("data", onData); reject(error); };
      call.once("data", onData); call.once("error", onError); call.write({ create_request: request });
    });
    try {
      return [await send({ key: Buffer.alloc(0) }),
        await send({ key: Buffer.from("a"), watch_id: "42" }),
        await send({ key: Buffer.from("a"), watch_id: "42" }),
        await send({ key: Buffer.from("z"), range_end: Buffer.from("a") }),
        await send({ key: Buffer.from("a"), start_revision: "-1" })];
    } finally { call.cancel(); client.close(); }
  };
  assert.deepEqual(await exchange(local.endpoint), await exchange(official.endpoint));
}));

test("watch authorization errors leave the stream usable", () => pair(async (a, b, local, official) => {
  const exchange = async (client, endpoint) => {
    await client.auth.addUser("root", "password");
    await client.auth.grantRole("root", "root");
    await client.auth.enable();
    const root = new EtcdClient({ endpoints: [endpoint], username: "root", password: "password" });
    const raw = new grpc.Client(new URL(endpoint).host, grpc.credentials.createInsecure());
    const definition = method("Watch", "Watch");
    const call = raw.makeBidiStreamRequest(definition.path, definition.requestSerialize, definition.responseDeserialize,
      new grpc.Metadata(), { deadline: Date.now() + 8000 });
    call.on("error", () => {});
    const send = () => new Promise((resolve, reject) => {
      const onData = (response) => { call.off("error", onError); resolve({ id: response.watch_id ?? "0",
        created: response.created ?? false, canceled: response.canceled ?? false, reason: response.cancel_reason ?? "" }); };
      const onError = (error) => { call.off("data", onData); reject(error); };
      call.once("data", onData); call.once("error", onError);
      call.write({ create_request: { key: Buffer.from("/watch") } });
    });
    try {
      const denied = await send();
      await root.auth.disable();
      return [denied, await send()];
    } finally { call.cancel(); raw.close(); root.close(); }
  };
  assert.deepEqual(await exchange(a, local.endpoint), await exchange(b, official.endpoint));
}));

test("watch fragments follow the configured response limit", { timeout: 90000 }, async () => {
  const fragments = async (endpoint, revision, count) => {
    const client = new grpc.Client(new URL(endpoint).host, grpc.credentials.createInsecure(), {
      "grpc.max_receive_message_length": 8 * 1024 * 1024,
    });
    const definition = method("Watch", "Watch");
    const call = client.makeBidiStreamRequest(definition.path, definition.requestSerialize, definition.responseDeserialize,
      new grpc.Metadata(), { deadline: Date.now() + 20000 });
    call.write({ create_request: { key: Buffer.from("/fragment/"), range_end: Buffer.from("/fragment0"),
      start_revision: revision, prev_kv: true, fragment: true } });
    try {
      const result = [];
      let received = 0;
      for await (const response of call) {
        const events = response.events ?? [];
        if (!events.length) continue;
        result.push({ fragment: Boolean(response.fragment), events: events.map((event) => ({
          key: event.kv.key.toString(), previous: event.prev_kv.value.length,
        })) });
        received += events.length;
        if (received === count) return result;
      }
      throw new Error("Watch ended before all events arrived");
    } finally { call.cancel(); client.close(); }
  };
  for (const [limit, count, bytes] of [[undefined, 3, 800000], [65536, 11, 60000]]) {
    const settings = limit === undefined ? {} : { maxRequestBytes: limit };
    await pair(async (a, b, local, official) => {
      for (let i = 0; i < count; i++) {
        await Promise.all([a, b].map((c) => c.put("/fragment/" + String(i).padStart(2, "0"), Buffer.alloc(bytes, i))));
      }
      const deleted = await Promise.all([a, b].map((c) => c.deletePrefix("/fragment/")));
      const [actual, expected] = await Promise.all([local, official].map((instance, i) =>
        fragments(instance.endpoint, deleted[i].header.revision, count)));
      assert.deepEqual(actual, expected);
      assert.ok(actual.length > 1);
    }, settings, settings);
  }
});

test("watch replays updates and deletion with previous values", () => pair(async (a, b) => {
  for (const value of ["one", "two"]) await same(a, b, (c) => c.put("/watch", value));
  await same(a, b, (c) => c.delete("/watch"));
  const read = async (c) => {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 4000);
    const events = [];
    try {
      for await (const response of c.watch("/watch", { startRevision: "2", previous: true, signal: controller.signal })) {
        events.push(...response.events ?? []);
        if (events.length >= 3) break;
      }
    } finally { clearTimeout(timer); controller.abort(); }
    return normalize(events);
  };
  assert.deepEqual(await read(a), await read(b));
}));

test("compacted watch boundaries survive snapshots from both servers", { timeout: 90000 }, () => pair(async (a, b) => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-watch-boundary-"));
  try {
    for (const [index, source] of [a, b].entries()) {
      await source.put("/boundary/put", "old");
      await source.put("/boundary/delete", "old");
      const revision = (await source.transaction().then(op.put("/boundary/put", "new"), op.delete("/boundary/delete")).commit()).header.revision;
      await source.compact(revision, true);
      const chunks = [];
      for await (const chunk of source.maintenance.snapshot()) chunks.push(chunk.blob);
      const [clientPort, peerPort] = await ports(2), endpoint = url(clientPort), peer = url(peerPort);
      const dataDir = join(directory, "data" + index);
      restoreSnapshot(Buffer.concat(chunks), { dataDir, listenPeerUrl: peer });
      const server = createEtcdServer({ dataDir, listenPeerUrl: peer, listenClientUrls: [endpoint] });
      const client = new EtcdClient({ endpoints: [endpoint] });
      const controller = new AbortController(), timer = setTimeout(() => controller.abort(), 10000);
      try {
        await server.start();
        await server.waitForReady();
        const events = [];
        for await (const response of client.watch("/boundary/", {
          prefix: true, startRevision: revision, previous: true, signal: controller.signal,
        })) {
          events.push(...response.events ?? []);
          if (events.length >= 2) break;
        }
        assert.deepEqual(events.map((event) => [event.type, event.kv.key.toString(), event.prev_kv])
          .sort((left, right) => left[1].localeCompare(right[1])),
        [["DELETE", "/boundary/delete", undefined], ["PUT", "/boundary/put", undefined]]);
      } finally {
        clearTimeout(timer); controller.abort(); client.close(); await server.close();
      }
    }
  } finally { await rm(directory, { recursive: true, force: true }); }
}));

test("range streams preserve the pinned revision", () => pair(async (a, b) => {
  for (const key of ["/a", "/b", "/c"]) await same(a, b, (c) => c.put(key, key));
  const collect = async (c) => {
    const chunks = [];
    for await (const chunk of c.rangeStream({ key: Buffer.from("/"), range_end: Buffer.from("0") })) {
      chunks.push(chunk.range_response);
    }
    return normalize({ kvs: chunks.flatMap((chunk) => chunk.kvs ?? []), final: chunks.at(-1) });
  };
  const [actual, expected] = await Promise.all([collect(a), collect(b)]);
  assert.deepEqual(actual.kvs, expected.kvs);
  assert.equal(actual.final.header.revision, expected.final.header.revision);
  assert.equal(actual.final.count, expected.final.count);
  for (const request of [
    { sort_target: "VALUE", sort_order: "ASCEND" },
    { sort_order: "DESCEND" },
    { min_mod_revision: "2" },
    { max_create_revision: "-1" },
  ]) {
    await same(a, b, async (c) => {
      const chunks = [];
      for await (const chunk of c.rangeStream({ key: Buffer.from("/"), range_end: Buffer.from("0"), ...request })) chunks.push(chunk);
      return chunks;
    });
  }
}));

test("authentication and role permissions match upstream", { timeout: 120000 }, () => pair(async (a, b, local, official) => {
  await same(a, b, (c) => c.auth.addUser("root", "root-password"));
  await same(a, b, (c) => c.auth.grantRole("root", "root"));
  await same(a, b, (c) => c.auth.addUser("app", "app-password"));
  await same(a, b, (c) => c.auth.addRole("app-role"));
  await same(a, b, (c) => c.auth.grantPermission("app-role", {
    permType: "READWRITE", key: Buffer.from("/app/"), range_end: Buffer.from("/app0"),
  }));
  await same(a, b, (c) => c.auth.grantRole("app", "app-role"));
  await same(a, b, (c) => c.auth.enable());
  const appA = new EtcdClient({ endpoints: [local.endpoint], username: "app", password: "app-password" });
  const appB = new EtcdClient({ endpoints: [official.endpoint], username: "app", password: "app-password" });
  try {
    await same(appA, appB, (c) => c.put("/app/key", "value"));
    await same(appA, appB, (c) => c.get("/app/key"));
    await same(appA, appB, (c) => c.put("/other/key", "denied"));
    await same(a, b, (c) => c.get("/app/key"));
  } finally { appA.close(); appB.close(); }
}));

test("authentication administration matches upstream", { timeout: 120000 }, () => pair(async (a, b, local, official) => {
  await same(a, b, (c) => c.auth.addUser("root", "root-password"));
  await same(a, b, (c) => c.auth.grantRole("root", "root"));
  await same(a, b, (c) => c.auth.addUser("app", "app-password"));
  await same(a, b, (c) => c.auth.addRole("app-role"));
  await same(a, b, (c) => c.auth.grantPermission("app-role", {
    permType: "READWRITE", key: Buffer.from("/app/"), range_end: Buffer.from("/app0"),
  }));
  await same(a, b, (c) => c.auth.grantRole("app", "app-role"));
  await same(a, b, (c) => c.auth.enable());
  const admins = [local, official].map(({ endpoint }) => new EtcdClient({
    endpoints: [endpoint], username: "root", password: "root-password", timeoutMs: 15000,
  }));
  try {
    const [left, right] = admins;
    for (const action of [
      (c) => c.auth.status(), (c) => c.auth.listUsers(), (c) => c.auth.listRoles(),
      (c) => c.auth.getUser("app"), (c) => c.auth.getRole("app-role"),
      (c) => c.auth.changePassword("app", "new-password"),
      (c) => c.auth.revokePermission("app-role", "/app/", "/app0"),
      (c) => c.auth.revokeRole("app", "app-role"), (c) => c.auth.deleteRole("app-role"),
      (c) => c.auth.deleteUser("app"), (c) => c.auth.listUsers(), (c) => c.auth.listRoles(),
      (c) => c.auth.disable(),
    ]) await same(left, right, action);
  } finally { for (const client of admins) client.close(); }
}, { bcryptCost: 4 }, { bcryptCost: 4 }));

test("password inputs and errors match upstream", { timeout: 45000 }, () => pair(async (a, b) => {
  const call = (method, request) => (client) => client.rpc("Auth", method, request);
  for (const [method, request] of [
    ["UserAdd", { name: "empty", password: "" }],
    ["UserAdd", { name: "provided", password: "value", hashedPassword: "invalid!" }],
    ["UserAdd", { name: "long", password: "é".repeat(37) }],
    ["UserAdd", { name: "nopass", options: { no_password: true } }],
    ["UserChangePassword", { name: "missing", hashedPassword: "invalid!" }],
    ["UserChangePassword", { name: "nopass", hashedPassword: "invalid!" }],
    ["UserChangePassword", { name: "provided", hashedPassword: "invalid!" }],
    ["UserChangePassword", { name: "provided", password: "", hashedPassword: "" }],
    ["UserChangePassword", { name: "provided", password: "restored", hashedPassword: "invalid!" }],
    ["UserChangePassword", { name: "provided", password: "é".repeat(37) }],
    ["UserAdd", { name: "root", password: "root-password" }],
    ["UserGrantRole", { user: "root", role: "root" }],
    ["AuthEnable", {}],
  ]) {
    const actual = await outcome(() => call(method, request)(a));
    const expected = await outcome(() => call(method, request)(b));
    assert.deepEqual(actual, expected, `${method} ${request.name ?? ""}`);
  }
  for (const client of [a, b]) {
    for (const [name, password] of [["empty", ""], ["provided", "restored"]]) {
      assert.ok((await client.auth.authenticate(name, password)).token);
    }
  }
}, { bcryptCost: 4 }, { bcryptCost: 4 }));

test("role permissions preserve overlapping ranges and the root role", () => pair(async (a, b) => {
  const call = (method, request) => (client) => client.rpc("Auth", method, request);
  const permission = (end, permType) => ({ name: "app", perm: {
    key: Buffer.from("a"), range_end: Buffer.from(end), permType,
  } });
  for (const [method, request] of [
    ["RoleAdd", { name: "root" }],
    ["RoleGet", { role: "root" }],
    ["RoleGrantPermission", { name: "root", perm: { key: Buffer.from("a"), permType: "READ" } }],
    ["RoleGet", { role: "root" }],
    ["RoleAdd", { name: "app" }],
    ["RoleGrantPermission", permission("c", "READ")],
    ["RoleGrantPermission", permission("d", "WRITE")],
    ["RoleGrantPermission", permission("d", "READ")],
    ["RoleGet", { role: "app" }],
    ["RoleRevokePermission", { role: "app", key: Buffer.from("a"), range_end: Buffer.from("d") }],
    ["RoleGet", { role: "app" }],
  ]) await same(a, b, call(method, request));
}));

test("locks and elections use upstream key conventions", () => pair(async (a, b) => {
  await same(a, b, async (c) => { const lease = await c.grantLease(30, 4567); return { id: lease.id, ttl: lease.ttl }; });
  const lock = (c) => c.rpc("Lock", "Lock", { name: Buffer.from("/lock"), lease: "4567" });
  const [left, right] = await Promise.all([lock(a), lock(b)]);
  assert.deepEqual(left.key, right.key);
  await same(a, b, (c) => c.rpc("Lock", "Unlock", { key: left.key }));
  const campaign = async (c) => (await c.rpc("Election", "Campaign", {
    name: Buffer.from("/election"), lease: "4567", value: Buffer.from("one"),
  })).leader;
  const [leaderA, leaderB] = await Promise.all([campaign(a), campaign(b)]);
  assert.deepEqual(normalize(leaderA), normalize(leaderB));
  await same(a, b, (c) => c.rpc("Election", "Proclaim", { leader: leaderA, value: Buffer.from("two") }));
  await same(a, b, (c) => c.rpc("Election", "Leader", { name: Buffer.from("/election") }));
  await same(a, b, (c) => c.rpc("Election", "Resign", { leader: leaderA }));
}));

test("coordination errors match upstream gRPC responses", () => pair(async (a, b) => {
  for (const [service, method, request] of [
    ["Lock", "Lock", { name: Buffer.from("/lock"), lease: "9999" }],
    ["Lock", "Unlock", {}],
    ["Election", "Campaign", { name: Buffer.from("/election"), lease: "9999" }],
    ["Election", "Proclaim", { leader: { key: Buffer.from("/missing"), rev: "5", lease: "9999" } }],
    ["Election", "Resign", { leader: { key: Buffer.from("/missing"), rev: "5", lease: "9999" } }],
  ]) {
    assert.deepEqual(await outcome(() => a.rpc(service, method, request)), await outcome(() => b.rpc(service, method, request)),
      `${service}.${method}`);
  }
}));

test("elections reuse and update a session value", () => pair(async (a, b) => {
  for (const client of [a, b]) await client.grantLease("60", "1234");
  const campaign = (value) => (client) => client.rpc("Election", "Campaign", {
    name: Buffer.alloc(0), lease: "1234", value: Buffer.from(value),
  });
  await same(a, b, campaign("first"));
  await same(a, b, campaign("second"));
  await same(a, b, (client) => client.rpc("Election", "Leader", { name: Buffer.alloc(0) }));
  for (const client of [a, b]) {
    await assert.rejects(client.rpc("Election", "Leader", { name: Buffer.from("missing") }),
      { status: grpc.status.UNKNOWN, message: "election: no leader" });
    for (const method of ["Proclaim", "Resign"]) {
      await assert.rejects(client.rpc("Election", method, {}),
        { status: grpc.status.UNKNOWN, message: '"leader" field must be provided' });
    }
  }
}));

test("client elections update reused session values", () => pair(async (a, b) => {
  for (const client of [a, b]) {
    const session = await client.session(60);
    try {
      const election = client.election("/client-election", session);
      const key = await election.campaign("first");
      const initial = await election.leader();
      assert.equal(initial.value.toString(), "first");
      assert.deepEqual(await election.campaign("second"), key);
      const updated = await election.leader();
      assert.equal(updated.value.toString(), "second");
      assert.ok(BigInt(updated.mod_revision) > BigInt(initial.mod_revision));
      await election.campaign("second");
      assert.equal((await election.leader()).mod_revision, updated.mod_revision);
      await client.election("/client-election", session).campaign("third");
      assert.equal((await election.leader()).value.toString(), "third");
      await election.resign();
    } finally { await session.close(); }
  }
}));

test("short lease grants use the server minimum", () => pair(async (a, b) => {
  for (const [id, ttl] of [["11", "0"], ["12", "-1"], ["13", "1"]]) {
    await same(a, b, async (c) => { const lease = await c.grantLease(ttl, id); return { id: lease.id, ttl: lease.ttl }; });
  }
}));

test("JSON gateway responses follow upstream protobuf JSON", () => pair(async (_a, _b, local, official) => {
  const key = Buffer.from("/json").toString("base64"), value = Buffer.from("value").toString("base64");
  const requests = [
    ["/v3/kv/put", { key, value }],
    ["/v3/kv/range", { key }],
    ["/v3/kv/txn", { success: [{ request_range: { key } }] }],
    ["/v3/kv/deleterange", { key }],
    ["/v3/kv/range", { key }],
  ];
  for (const [path, body] of requests) {
    const responses = await Promise.all([local.endpoint, official.endpoint].map(async (endpoint) => {
      const response = await fetch(endpoint + path, {
        method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body),
      });
      return { status: response.status, body: normalize(await response.json()) };
    }));
    assert.deepEqual(responses[0], responses[1], path);
  }
}));

test("watch streams remain active after the client half-closes", () => pair(async (a, b, local, official) => {
  for (const [client, endpoint] of [[a, local.endpoint], [b, official.endpoint]]) {
    const connection = new grpc.Client(new URL(endpoint).host, grpc.credentials.createInsecure());
    const definition = method("Watch", "Watch");
    const stream = connection.makeBidiStreamRequest(definition.path, definition.requestSerialize,
      definition.responseDeserialize, new grpc.Metadata(), { deadline: Date.now() + 5000 });
    try {
      const responses = stream[Symbol.asyncIterator]();
      stream.end({ create_request: { key: Buffer.from("/half-close") } });
      const created = await responses.next();
      assert.equal(created.value.created, true);
      await client.put("/half-close", "value");
      const update = await responses.next();
      assert.equal(update.value.events[0].kv.value.toString(), "value");
    } finally { stream.cancel(); connection.close(); }
  }
}));

test("JSON gateway accepts multiple watch and keepalive requests", () => pair(async (a, b, local, official) => {
  const key = Buffer.from("/stream").toString("base64");
  const exchange = async (endpoint, path, messages, count) => {
    const controller = new AbortController();
    try {
      const response = await fetch(endpoint + path, { method: "POST", headers: { "content-type": "application/json" },
        body: messages.map((message) => JSON.stringify(message)).join("\n"), signal: controller.signal });
      assert.equal(response.status, 200);
      const reader = response.body.getReader(), decoder = new TextDecoder();
      let pending = ""; const results = [];
      while (results.length < count) {
        const { done, value } = await reader.read();
        if (done) break;
        pending += decoder.decode(value, { stream: true });
        const lines = pending.split("\n"); pending = lines.pop();
        for (const line of lines) if (line) results.push(normalize(JSON.parse(line)));
      }
      assert.equal(results.length, count);
      return results;
    } finally { controller.abort(); }
  };
  const watch = [{ create_request: { key } }, { create_request: { key } }, { cancel_request: { watch_id: "0" } }];
  assert.deepEqual(await exchange(local.endpoint, "/v3/watch", watch, 3),
    await exchange(official.endpoint, "/v3/watch", watch, 3));
  for (const client of [a, b]) await client.grantLease("60", "1234");
  const keepalive = [{ ID: "1234" }, { ID: "1234" }, { ID: "9999" }];
  assert.deepEqual(await exchange(local.endpoint, "/v3/lease/keepalive", keepalive, 3),
    await exchange(official.endpoint, "/v3/lease/keepalive", keepalive, 3));
}));

test("HTTP health and version endpoints share the gRPC listener", () => pair(async (_a, _b, local, official) => {
  for (const path of ["/health", "/health?serializable=true", "/livez", "/readyz", "/livez/serializable_read",
    "/readyz/linearizable_read", "/readyz/non_learner", "/readyz?exclude=linearizable_read"]) {
    const responses = await Promise.all([local.endpoint, official.endpoint].map(async (endpoint) => {
      const response = await fetch(endpoint + path);
      return { status: response.status, body: await response.text() };
    }));
    assert.deepEqual(responses[0], responses[1], path);
  }
  for (const endpoint of [local.endpoint, official.endpoint]) {
    const response = await fetch(endpoint + "/health", { method: "POST" });
    assert.equal(response.status, 405);
    assert.equal(response.headers.get("allow"), "GET");
    await response.text();
  }
  const versions = await Promise.all([local.endpoint, official.endpoint].map(async (endpoint) =>
    (await fetch(endpoint + "/version")).json()));
  assert.deepEqual(versions[0], versions[1]);
}));

test("keyspace hashes use upstream revision and protobuf encoding", () => pair(async (a, b) => {
  const hash = (revision) => (c) => c.maintenance.hash(revision);
  await same(a, b, hash());
  await same(a, b, (c) => c.put("/a", "one"));
  await same(a, b, hash());
  await same(a, b, (c) => c.transaction().then(op.put("/c", "z"), op.put("/b", "y")).commit());
  await same(a, b, (c) => c.put("/a", "two"));
  await same(a, b, (c) => c.delete("/b"));
  for (const revision of ["2", "3", "4", "0", "99"]) await same(a, b, hash(revision));
  await same(a, b, (c) => c.compact("3", true));
  for (const revision of ["2", "3", "4", "0"]) await same(a, b, hash(revision));
}));

test("upstream snapshots restore keys, leases and authentication", { timeout: 45000 }, () => pair(async (_a, b, _local, reference) => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-import-test-"));
  let official, restored, server;
  try {
    await b.put("/old", "first");
    await b.transaction().then(...Array.from({ length: 80 }, (_, i) => op.put("/items/" + String(i).padStart(3, "0"), "x".repeat(100)))).commit();
    await b.delete("/old");
    await b.grantLease(60, 123);
    await b.put("/leased", "value", { lease: 123 });
    await b.compact("3", true);
    await b.auth.addUser("root", "root-password");
    await b.auth.grantRole("root", "root");
    await b.auth.enable();
    official = new EtcdClient({ endpoints: [reference.endpoint], username: "root", password: "root-password" });
    const chunks = [];
    for await (const chunk of official.maintenance.snapshot()) chunks.push(chunk.blob);
    const [clientPort, peerPort] = await ports(2), peer = url(peerPort), endpoint = url(clientPort);
    const dataDir = join(directory, "member");
    restoreSnapshot(Buffer.concat(chunks), { dataDir, listenPeerUrl: peer });
    server = createEtcdServer({ dataDir, listenPeerUrl: peer, listenClientUrls: [endpoint] });
    await server.start();
    await server.waitForReady();
    restored = new EtcdClient({ endpoints: [endpoint], username: "root", password: "root-password" });
    assert.deepEqual(normalize(await restored.getPrefix("/items/")), normalize(await official.getPrefix("/items/")));
    assert.equal((await restored.get("/leased")).toString(), "value");
    assert.equal((await restored.leaseTimeToLive("123", true)).keys[0].toString(), "/leased");
    assert.equal((await restored.auth.status()).enabled, true);
  } finally {
    official?.close(); restored?.close(); await server?.close(); await rm(directory, { recursive: true, force: true });
  }
}));

test("upstream restores TypeScript snapshots", { timeout: 90000, skip: !process.env.ETCDUTL_REFERENCE_BINARY }, async () => {
  const local = await native();
  let upstream, authenticated;
  try {
    const c = local.client;
    await c.put("/old", "first");
    await c.transaction().then(...Array.from({ length: 80 }, (_, i) => op.put("/items/" + String(i).padStart(3, "0"), "x".repeat(100)))).commit();
    await c.delete("/old");
    await c.grantLease(60, 123);
    await c.put("/leased", "value", { lease: 123 });
    await c.compact("3", true);
    await c.auth.addUser("root", "root-password");
    await c.auth.grantRole("root", "root");
    await c.auth.enable();
    authenticated = new EtcdClient({ endpoints: [local.endpoint], username: "root", password: "root-password" });
    const chunks = [];
    for await (const chunk of authenticated.maintenance.snapshot()) chunks.push(chunk.blob);
    const snapshot = join(local.directory, "export.snap");
    await writeFile(snapshot, Buffer.concat(chunks));
    const { stdout } = await promisify(execFile)(process.env.ETCDUTL_REFERENCE_BINARY, ["snapshot", "status", snapshot, "-w", "json"]);
    assert.equal(JSON.parse(stdout).revision, 5);
    upstream = await reference({ snapshot, username: "root", password: "root-password" });
    const restored = new EtcdClient({ endpoints: [upstream.endpoint], username: "root", password: "root-password" });
    try {
      assert.deepEqual(normalize(await restored.getPrefix("/items/")), normalize(await authenticated.getPrefix("/items/")));
      assert.equal((await restored.get("/leased")).toString(), "value");
      assert.equal((await restored.leaseTimeToLive("123", true)).keys[0].toString(), "/leased");
      assert.equal((await restored.auth.status()).enabled, true);
    } finally { restored.close(); }
  } finally {
    authenticated?.close(); await upstream?.close(); await local.close();
  }
});

test("nested transaction validation and limited sorted ranges match upstream", () => pair(async (a, b) => {
  const duplicate = op.txn({ success: [op.put("x", "a"), op.put("x", "b")] });
  for (const client of [a, b]) {
    await assert.rejects(client.txn({ success: [duplicate], failure: [op.put("", "bad")] }), /key is not provided/);
  }
  for (const client of [a, b]) {
    for (const key of ["d", "c", "a", "b"]) await client.put(key, key === "d" ? "0" : key);
  }
  for (const sort_target of ["CREATE", "VALUE", "MOD"]) {
    for (const sort_order of ["NONE", "ASCEND", "DESCEND"]) {
      for (const options of [{}, { min_create_revision: "3" }, { max_mod_revision: "2" }]) {
        await same(a, b, (c) => c.range({ key: Buffer.from("a"), range_end: Buffer.from("z"), limit: "1",
          sort_target, sort_order, ...options }));
      }
    }
  }
}));
