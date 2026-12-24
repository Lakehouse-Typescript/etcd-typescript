import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, readdirSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import * as grpc from "@grpc/grpc-js";
import { EtcdClient, compare, op } from "../dist/index.js";
import { createEtcdServer, createJoiningEtcdServer, restoreSnapshot } from "../dist/server/index.js";
import { memberId, clusterId } from "../dist/raft/identity.js";
import { Raft } from "../dist/raft/node.js";
import { identityFor } from "../dist/server/config.js";
import { decodeRaftMessage, encodeRaftMessage, RaftMessageType } from "../dist/raft/codec.js";
import { decodeInternalRequest, encodeAnnouncement, encodeInternalRequest } from "../dist/raft/requests.js";
import { method } from "../dist/protocol/schema.js";
import { BoltReader } from "../dist/storage/bolt.js";
import { native, ports, retry, url } from "./support.mjs";

test("readiness waits for the member announcement", { timeout: 15000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-publication-"));
  const [clientPort, peerPort] = await ports(2);
  const endpoint = url(clientPort);
  const server = createEtcdServer({ name: "publisher", dataDir: directory,
    listenClientUrls: [endpoint], listenPeerUrl: url(peerPort) });
  const execute = server.raft.execute.bind(server.raft);
  const grpcClient = new grpc.Client(new URL(endpoint).host, grpc.credentials.createInsecure());
  let release, entered, calls = 0;
  const gate = new Promise((resolve) => { release = resolve; });
  const started = new Promise((resolve) => { entered = resolve; });
  server.raft.execute = async (operation) => {
    if (operation.kind === "announce") { calls++; entered(); await gate; }
    return execute(operation);
  };
  try {
    await server.start();
    let ready = false;
    const waiting = server.waitForReady().then(() => { ready = true; });
    await started;
    let rpcDone = false, httpDone = false;
    const range = method("KV", "Range");
    const read = new Promise((resolve, reject) => grpcClient.makeUnaryRequest(range.path, range.requestSerialize,
      range.responseDeserialize, { key: Buffer.from("/key"), serializable: true }, new grpc.Metadata(),
      { deadline: Date.now() + 10000 }, (error, response) => error ? reject(error) : resolve(response)))
      .then((response) => { rpcDone = true; return response; });
    const version = fetch(endpoint + "/version", { signal: AbortSignal.timeout(10000) })
      .then((response) => { httpDone = true; return response; });
    await delay(50);
    assert.equal(ready, false);
    assert.equal(rpcDone, false);
    assert.equal(httpDone, false);
    assert.equal(calls, 1);
    release();
    await waiting;
    assert.equal((await read).count ?? "0", "0");
    assert.equal((await version).status, 200);
    const member = server.raft.configuration.members.find((item) => item.id === server.status().memberId);
    assert.equal(member.name, "publisher");
    assert.deepEqual(member.clientUrls, [endpoint]);
  } finally {
    release();
    grpcClient.close();
    await server.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("shutdown completes when the graceful gRPC callback remains pending", { timeout: 15000 }, async () => {
  const instance = await native();
  const grpc = instance.server.grpc.server;
  const forceShutdown = grpc.forceShutdown.bind(grpc);
  let forced = false;
  grpc.tryShutdown = () => {};
  grpc.forceShutdown = () => { forced = true; forceShutdown(); };
  try {
    await instance.server.close();
    assert.equal(forced, true);
  } finally { await instance.close(); }
});

test("stopping a starting member releases waiting clients", { timeout: 15000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-starting-stop-"));
  const [a, b, c, d, e] = await ports(5);
  const endpoint = url(a), gateway = url(b), peers = [c, d, e].map(url);
  const server = createEtcdServer({ name: "a", dataDir: directory, listenClientUrls: [endpoint],
    listenGatewayUrl: gateway, listenPeerUrl: peers[0], initialCluster: { a: peers[0], b: peers[1], c: peers[2] } });
  const client = new grpc.Client(new URL(endpoint).host, grpc.credentials.createInsecure());
  try {
    await server.start();
    const range = method("KV", "Range");
    const read = new Promise((resolve, reject) => client.makeUnaryRequest(range.path, range.requestSerialize,
      range.responseDeserialize, { key: Buffer.from("/key"), serializable: true }, new grpc.Metadata(),
      { deadline: Date.now() + 10000 }, (error, response) => error ? reject(error) : resolve(response)));
    const rejected = assert.rejects(read, { code: grpc.status.UNAVAILABLE });
    const version = fetch(gateway + "/version", { signal: AbortSignal.timeout(10000) });
    await retry(async () => assert.equal(server.readiness.waiters.size, 2));
    await server.close();
    await rejected;
    assert.equal((await version).status, 503);
  } finally { client.close(); await server.close(); await rm(directory, { recursive: true, force: true }); }
});

test("shutdown transfers leadership to a live voter", { timeout: 30000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-shutdown-transfer-"));
  try {
    for (const peerProtocol of ["etcd", "native"]) {
      const addresses = (await ports(6)).map(url);
      const peers = [addresses[1], addresses[3], addresses[5]];
      const initialCluster = Object.fromEntries(peers.map((peer, index) => ["n" + index, peer]));
      const peerSecret = randomBytes(32);
      const servers = peers.map((peer, index) => createEtcdServer({
        name: "n" + index, dataDir: join(directory, peerProtocol, String(index)), initialCluster,
        listenClientUrls: [addresses[index * 2]], listenPeerUrl: peer, peerProtocol, peerSecret,
        heartbeatMs: 75, electionMinMs: 1500, electionMaxMs: 2500,
      }));
      try {
        await Promise.all(servers.map((server) => server.start()));
        await Promise.all(servers.map((server) => server.waitForReady()));
        const leader = servers.find((server) => server.status().role === "leader");
        assert.ok(leader);
        const survivors = servers.filter((server) => server !== leader);
        await leader.close();
        await retry(() => {
          const next = survivors.find((server) => server.status().role === "leader");
          assert.ok(next);
          assert.ok(survivors.every((server) => server.status().leaderId === next.status().memberId));
        }, 1200);
      } finally {
        for (const server of servers) server.raft.close();
        await Promise.all(servers.map((server) => server.close()));
      }
    }
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("Raft elections honor the pre-vote setting", { timeout: 10000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-pre-vote-"));
  try {
    for (const preVote of [true, false]) {
      const votes = [];
      const identity = identityFor({ name: "a", initialCluster: { a: "http://127.0.0.1:2380", b: "http://127.0.0.1:2381" } });
      const raft = new Raft({ directory: join(directory, String(preVote)), identity, preVote,
        heartbeatMs: 20, electionMinMs: 100, electionMaxMs: 200,
        transport: { vote: async (_member, request) => { votes.push(request); return { term: 0, granted: false }; } } });
      try {
        raft.start();
        await retry(() => assert.ok(votes.length), 3000);
        assert.equal(Boolean(votes[0].preVote), preVote);
      } finally { raft.close(); }
    }
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("a new voter has time to establish its first connection", { timeout: 15000 }, async () => {
  const instance = await native({ heartbeatMs: 50, electionMinMs: 350, electionMaxMs: 700 });
  try {
    await delay(800);
    const [peerPort] = await ports(1);
    await instance.client.cluster.add([url(peerPort)]);
    await delay(150);
    assert.equal(instance.server.status().role, "leader");
    await retry(() => assert.equal(instance.server.status().role, "follower"), 2500);
  } finally { await instance.close(); }
});

test("a delayed voter can restore quorum after the leader steps down", { timeout: 25000 }, async () => {
  const instance = await native({ heartbeatMs: 50, electionMinMs: 350, electionMaxMs: 700 });
  const [clientPort, peerPort] = await ports(2);
  const peer = url(peerPort);
  let second;
  try {
    await instance.client.cluster.add([peer]);
    await retry(() => assert.equal(instance.server.status().role, "follower"), 4000);
    second = await createJoiningEtcdServer({ name: "second", dataDir: join(instance.directory, "second"),
      listenClientUrls: [url(clientPort)], listenPeerUrl: peer, heartbeatMs: 50, electionMinMs: 350, electionMaxMs: 700,
      initialCluster: { default: instance.peer, second: peer } });
    await second.start();
    await retry(() => instance.client.put("/recovered", "value"), 12000);
    assert.equal((await instance.client.get("/recovered")).toString(), "value");
  } finally { await second?.close(); await instance.close(); }
});

test("the JSON gateway can be disabled independently of gRPC", async () => {
  const instance = await native({ enableGrpcGateway: false });
  try {
    assert.equal((await fetch(instance.endpoint + "/version")).status, 200);
    assert.equal((await fetch(instance.endpoint + "/v3/kv/put", { method: "POST", body: "{}" })).status, 404);
    await instance.client.put("/grpc", "available");
    assert.equal((await instance.client.get("/grpc")).toString(), "available");
  } finally { await instance.close(); }
});

test("metrics report the member identity, role, and storage limits", async () => {
  const instance = await native();
  try {
    const response = await fetch(instance.endpoint + "/metrics");
    const metrics = await response.text();
    const status = await instance.client.maintenance.status();
    assert.match(metrics, /# TYPE etcd_server_is_learner gauge\netcd_server_is_learner 0\n/);
    assert.ok(metrics.includes('etcd_server_id{server_id="' + BigInt(status.header.member_id).toString(16) + '"} 1\n'));
    assert.match(metrics, /etcd_server_version\{server_version="3\.7\.0"\} 1\n/);
    assert.match(metrics, /etcd_server_quota_backend_bytes 2147483648\n/);
    assert.ok(metrics.includes("etcd_server_proposals_committed_total " + status.raftIndex + "\n"));
  } finally { await instance.close(); }
});

test("backend batches flush on the interval and operation limit", { timeout: 30000 }, async () => {
  for (const settings of [
    { backendBatchIntervalMs: 50, backendBatchLimit: 10000 },
    { backendBatchIntervalMs: 10000, backendBatchLimit: 1 },
  ]) {
    const instance = await native(settings);
    try {
      await instance.client.put("/batch", "value");
      const applied = BigInt((await instance.client.maintenance.status()).raftAppliedIndex);
      const check = () => {
        const backend = new BoltReader(readFileSync(join(instance.directory, "data", "member", "snap", "db")));
        const index = backend.bucket("meta").find(({ key }) => key.toString() === "consistent_index").value.readBigUInt64BE();
        assert.ok(index >= applied);
        assert.equal(backend.bucket("key").length, 1);
      };
      if (settings.backendBatchLimit === 1) check();
      else await retry(check, 2000);
    } finally { await instance.close(); }
  }
});

test("compaction retains allocated backend pages until defragmentation", { timeout: 30000 }, async () => {
  const instance = await native({ backendBatchLimit: 1 });
  try {
    for (let i = 0; i < 6; i++) await instance.client.put("/pages", Buffer.alloc(128 * 1024, i));
    const before = await instance.client.maintenance.status();
    const revision = (await instance.client.range({ key: Buffer.from("/pages") })).header.revision;
    await instance.client.compact(revision, true);
    const compacted = await instance.client.maintenance.status();
    assert.ok(BigInt(compacted.dbSize) >= BigInt(before.dbSize));
    assert.ok(BigInt(compacted.dbSizeInUse) < BigInt(compacted.dbSize));
    await instance.client.rpc("Maintenance", "Hash");
    const chunks = [];
    for await (const chunk of instance.client.maintenance.snapshot()) chunks.push(chunk.blob);
    assert.equal(BigInt(Buffer.concat(chunks).length - 32), BigInt(compacted.dbSize));
    assert.deepEqual(readdirSync(join(instance.directory, "data", "member", "snap")).filter((name) => name.endsWith(".snap")), []);
    await instance.client.maintenance.defragment();
    const defragmented = await instance.client.maintenance.status();
    assert.ok(BigInt(defragmented.dbSize) < BigInt(compacted.dbSize));
    assert.equal((await instance.client.get("/pages")).length, 128 * 1024);
  } finally { await instance.close(); }
});

test("physical compaction commits the local backend before replying", { timeout: 30000 }, async () => {
  const instance = await native();
  try {
    let revision;
    for (const value of ["first", "second", "third"]) {
      revision = (await instance.client.put("/compact", value)).header.revision;
    }
    await instance.client.compact(revision, true);
    const backend = new BoltReader(readFileSync(join(instance.directory, "data", "member", "snap", "db")));
    const compacted = backend.bucket("meta").find(({ key }) => key.toString() === "finishedCompactRev");
    assert.equal(compacted.value.readBigUInt64BE().toString(), revision);
    assert.equal(backend.bucket("key").length, 1);
  } finally { await instance.close(); }
});

test("physical compaction flushes an already compacted revision", { timeout: 30000 }, async () => {
  const instance = await native();
  try {
    const revision = (await instance.client.put("/compact", "value")).header.revision;
    await instance.client.compact(revision);
    await assert.rejects(instance.client.compact(revision, true), { status: grpc.status.OUT_OF_RANGE });
    const backend = new BoltReader(readFileSync(join(instance.directory, "data", "member", "snap", "db")));
    const compacted = backend.bucket("meta").find(({ key }) => key.toString() === "finishedCompactRev");
    assert.equal(compacted.value.readBigUInt64BE().toString(), revision);
  } finally { await instance.close(); }
});

test("zero compaction is recorded in the backend", { timeout: 30000 }, async () => {
  const instance = await native();
  try {
    await instance.client.put("/compact", "value");
    await instance.client.compact("0", true);
    const backend = new BoltReader(readFileSync(join(instance.directory, "data", "member", "snap", "db")));
    const compacted = backend.bucket("meta").find(({ key }) => key.toString() === "finishedCompactRev");
    assert.equal(compacted.value.readBigUInt64BE(), 0n);
    await assert.rejects(instance.client.txn({ success: [
      { request_range: { key: Buffer.from("/compact"), revision: "-1" } },
    ] }), { status: grpc.status.OUT_OF_RANGE });
  } finally { await instance.close(); }
});

test("member IDs follow the upstream bootstrap rules", () => {
  assert.equal(memberId(["http://10.0.0.8:2379"]), "14544069596553697298");
  assert.equal(memberId(["http://10.0.0.2:2379", "http://10.0.0.1:2379"]), "16552244735972308939");
  assert.equal(clusterId(["20", "10"]), clusterId(["10", "20"]));
});

test("the configured learner limit applies to membership changes", async () => {
  const instance = await native({ maxLearners: 2 });
  try {
    const peers = (await ports(3)).map(url);
    const first = await instance.client.cluster.add([peers[0]], true);
    await instance.client.cluster.add([peers[1]], true);
    await assert.rejects(instance.client.cluster.add([peers[2]], true), {
      status: 9, message: "etcdserver: too many learner members in cluster",
    });
    await instance.client.cluster.remove(first.member.ID);
    assert.equal((await instance.client.cluster.add([peers[2]], true)).member.isLearner, true);
  } finally { await instance.close(); }
});

test("Raft messages decode upstream protobuf bytes", () => {
  // Encoded with go.etcd.io/raft/v3 v3.7.0 proto.Marshal.
  const bytes = Buffer.from("0803100c182220092808302a3a0d08001009182b220576616c756540296207636f6e74657874", "hex");
  const message = decodeRaftMessage(bytes);
  assert.equal(message.type, RaftMessageType.App);
  assert.equal(message.to, "12");
  assert.equal(message.from, "34");
  assert.equal(message.index, 42);
  assert.equal(message.entries[0].data.toString(), "value");
  assert.equal(message.context.toString(), "context");
  assert.deepEqual(decodeRaftMessage(encodeRaftMessage(message)), message);
});

test("etcd Raft requests match upstream protobuf fields", () => {
  // Encoded with etcd v3.7.0 proto.Marshal.
  const hex = {
    put: "220f0a042f6b6579120576616c7565187ba2060b084d1205616c6963651805",
    lease: "4204083c107ba2060b084d1205616c6963651805",
    permission: "a2060b084d1205616c69636518059a4b120a04726f6c65120a080212022f611a022f62",
    announce: "a2060b084d1205616c6963651805aa5121080c121d0a046e6f64651215687474703a2f2f6c6f63616c686f73743a32333739",
  };
  const decoded = Object.fromEntries(Object.entries(hex).map(([key, bytes]) => [key, decodeInternalRequest(Buffer.from(bytes, "hex"), 1234)]));
  assert.equal(decoded.put.entry.command.request.key.toString(), "/key");
  assert.deepEqual(decoded.put.entry.identity, { name: "alice", revision: "5" });
  assert.deepEqual(decodeInternalRequest(encodeInternalRequest(decoded.put.entry, "77")).entry, decoded.put.entry);
  assert.deepEqual(decoded.lease.entry.command, { kind: "leaseGrant", id: "123", ttl: "60", now: "1234" });
  assert.equal(decoded.permission.entry.command.command.permission.permType, 2);
  assert.deepEqual(decodeInternalRequest(encodeAnnouncement("12", "node", ["http://localhost:2379"], "77")),
    { kind: "announce", id: "77", memberId: "12", name: "node", clientUrls: ["http://localhost:2379"] });
});

test("transactions serialize concurrent updates", { timeout: 90000 }, async () => {
  const instance = await native();
  try {
    const { client } = instance;
    await client.put("/counter", "0");
    await Promise.all(Array.from({ length: 25 }, (_, worker) => {
      let attempts = 0;
      return retry(async () => {
        const result = await client.range({ key: Buffer.from("/counter") });
        const kv = result.kvs[0];
        const update = await client.transaction().if(compare("/counter", "MOD", "EQUAL", kv.mod_revision))
          .then(op.put("/counter", String(Number(kv.value.toString()) + 1))).commit();
        if (!update.succeeded) {
          await new Promise((resolve) => setTimeout(resolve, (worker * 17 + attempts++ * 11) % 31));
          throw new Error("Concurrent update");
        }
      }, 60000);
    }));
    assert.equal((await client.get("/counter")).toString(), "25");
  } finally { await instance.close(); }
});

test("connections wait for a delayed endpoint within the call deadline", { timeout: 12000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-delayed-endpoint-"));
  const [clientPort, peerPort] = (await ports(2)).map(url);
  const server = createEtcdServer({ dataDir: directory, listenClientUrls: [clientPort], listenPeerUrl: peerPort });
  const client = new EtcdClient({ endpoints: [clientPort], timeoutMs: 8000, connectTimeoutMs: 200 });
  try {
    const read = client.get("/missing");
    await new Promise((resolve) => setTimeout(resolve, 600));
    await server.start();
    assert.equal(await read, undefined);
  } finally { client.close(); await server.close(); await rm(directory, { recursive: true, force: true }); }
});

test("configured request limits apply to writes and transactions", async () => {
  const instance = await native({ maxRequestBytes: 512, maxTxnOps: 2 });
  try {
    const { client } = instance;
    await client.put("/small", "value");
    await assert.rejects(client.put("/large", Buffer.alloc(600)), {
      status: 3, message: "etcdserver: request is too large",
    });
    const read = { request_range: { key: Buffer.from("/small") } };
    await assert.rejects(client.rpc("KV", "Txn", { success: [read, read, read] }), {
      status: 3, message: "etcdserver: too many operations in txn request",
    });
    assert.equal((await client.get("/small")).toString(), "value");
  } finally { await instance.close(); }
});

test("leases expire attached keys and deliver a delete watch", { timeout: 15000 }, async () => {
  const instance = await native();
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 10000);
  try {
    const lease = await instance.client.grantLease(2);
    const put = await instance.client.put("/temporary", "value", { lease: lease.id });
    for (const sort_target of ["KEY", "VALUE", "MOD"]) {
      const result = await instance.client.range({ key: Buffer.from("/temporary"), keys_only: true, sort_target });
      assert.equal(result.kvs[0].value.length, 0);
      assert.equal(result.kvs[0].lease, sort_target === "VALUE" ? lease.id : "0");
    }
    let deleted;
    for await (const response of instance.client.watch("/temporary", {
      startRevision: String(BigInt(put.header.revision) + 1n), previous: true, signal: controller.signal,
    })) {
      deleted = response.events.find((event) => event.type === "DELETE");
      if (deleted) break;
    }
    assert.equal(deleted?.prev_kv?.value.toString(), "value");
    assert.equal(await instance.client.get("/temporary"), undefined);
    assert.equal((await instance.client.leaseTimeToLive(lease.id)).TTL, "-1");
  } finally { clearTimeout(timer); controller.abort(); await instance.close(); }
});

test("authentication enforces role ranges and refreshes tokens", { timeout: 30000 }, async () => {
  const instance = await native();
  const root = new EtcdClient({ endpoints: [instance.endpoint], username: "root", password: "root-password" });
  const user = new EtcdClient({ endpoints: [instance.endpoint], username: "app", password: "app-password" });
  const invalid = new EtcdClient({ endpoints: [instance.endpoint], token: "invalid", timeoutMs: 1500 });
  try {
    const auth = instance.client.auth;
    await auth.addUser("root", "root-password");
    await auth.grantRole("root", "root");
    await auth.addUser("app", "app-password");
    await auth.addRole("app-role");
    await auth.grantPermission("app-role", { permType: "READWRITE", key: Buffer.from("/app/"), range_end: Buffer.from("/app0") });
    await auth.grantRole("app", "app-role");
    await auth.enable();
    await assert.rejects(invalid.keepAliveOnce("123", { timeoutMs: 1500 }), (error) => error.status === 16);
    await user.put("/app/key", "allowed");
    assert.equal((await user.get("/app/key")).toString(), "allowed");
    await assert.rejects(user.put("/other/key", "denied"), (error) => error.status === 7);
    await assert.rejects(instance.client.get("/app/key"), (error) => error.status === 3);
    await root.auth.grantPermission("app-role", { permType: "READ", key: Buffer.from("/other/"), range_end: Buffer.from("/other0") });
    assert.equal(await user.get("/other/key"), undefined);
    await assert.rejects(user.put("/other/key", "denied"), (error) => error.status === 7);
  } finally { root.close(); user.close(); invalid.close(); await instance.close(); }
});

test("JSON gateway shares state with gRPC", async () => {
  const instance = await native({ gateway: true });
  const post = async (path, data) => {
    const response = await fetch(instance.gateway + path, {
      method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(data),
    });
    assert.equal(response.status, 200);
    return response.json();
  };
  try {
    const key = Buffer.from("/gateway").toString("base64"), value = Buffer.from("json").toString("base64");
    await post("/v3/kv/put", { key, value });
    assert.equal((await instance.client.get("/gateway")).toString(), "json");
    const range = await post("/v3/kv/range", { key });
    assert.equal(range.kvs[0].value, value);
    assert.equal((await fetch(instance.gateway + "/health")).status, 200);
    assert.match(await (await fetch(instance.gateway + "/metrics")).text(), /etcd_server_has_leader 1/);
  } finally { await instance.close(); }
});

test("snapshot restores history and bumps the revision", { timeout: 20000 }, async () => {
  const instance = await native({ snapshotCount: 4 });
  const directory = await mkdtemp(join(tmpdir(), "etcd-restore-test-"));
  let server, client;
  try {
    await instance.client.put("/key", "first");
    const latest = await instance.client.put("/key", "second");
    const chunks = [];
    for await (const chunk of instance.client.maintenance.snapshot()) chunks.push(chunk.blob);
    const snapshot = Buffer.concat(chunks);
    const [clientPort, peerPort] = await ports(2);
    const peer = url(peerPort), dataDir = join(directory, "restored"), walDir = join(directory, "wal");
    mkdirSync(dataDir);
    restoreSnapshot(snapshot, { dataDir, walDir, listenPeerUrl: peer, bumpRevision: 100, markCompacted: true });
    assert.ok(existsSync(walDir));
    assert.equal(existsSync(join(dataDir, "member", "wal")), false);
    assert.throws(() => restoreSnapshot(snapshot, { dataDir: join(directory, "other"), walDir }), /WAL directory/);
    server = createEtcdServer({ dataDir, walDir, listenPeerUrl: peer, listenClientUrls: [url(clientPort)] });
    await server.start();
    await server.waitForReady();
    client = new EtcdClient({ endpoints: [url(clientPort)] });
    const result = await client.range({ key: Buffer.from("/key") });
    assert.equal(result.kvs[0].value.toString(), "second");
    assert.equal(BigInt(result.header.revision), BigInt(latest.header.revision) + 100n);
    await assert.rejects(client.range({ key: Buffer.from("/key"), revision: latest.header.revision }), (error) => error.status === 11);
    const damaged = Buffer.from(snapshot);
    damaged[0] ^= 1;
    assert.throws(() => restoreSnapshot(damaged, { dataDir: join(directory, "damaged") }), /checksum/);
  } finally {
    client?.close(); await server?.close(); await instance.close(); await rm(directory, { recursive: true, force: true });
  }
});

test("three members elect a leader, recover and replicate after failover", { timeout: 45000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-cluster-test-"));
  const allocated = await ports(6), peers = [0, 1, 2].map((i) => url(allocated[2 * i + 1]));
  const endpoints = [0, 1, 2].map((i) => url(allocated[2 * i]));
  const initialCluster = Object.fromEntries(peers.map((peer, i) => ["n" + i, peer]));
  const peerSecret = randomBytes(32), clusterToken = randomBytes(16).toString("hex");
  const options = peers.map((peer, i) => ({ name: "n" + i, dataDir: join(directory, "n" + i),
    listenPeerUrl: peer, listenClientUrls: [endpoints[i]], initialCluster, peerSecret, clusterToken, snapshotCount: 8 }));
  const servers = options.map((option) => createEtcdServer(option));
  const clients = endpoints.map((endpoint) => new EtcdClient({ endpoints: [endpoint], timeoutMs: 2500, connectTimeoutMs: 500 }));
  try {
    await Promise.all(servers.map((server) => server.start()));
    await Promise.all(servers.map((server) => retry(() => server.waitForReady())));
    await clients[0].put("/before", "one");
    const leader = servers.findIndex((server) => server.status().role === "leader");
    assert.notEqual(leader, -1);
    await servers[leader].close();
    const survivor = (leader + 1) % 3;
    await retry(() => clients[survivor].get("/before"));
    await clients[survivor].put("/after", "two");
    servers[leader] = createEtcdServer(options[leader]);
    await servers[leader].start();
    await retry(() => servers[leader].waitForReady());
    assert.equal((await clients[leader].get("/after")).toString(), "two");
    for (let i = 0; i < 12; i++) await clients[survivor].put("/log/" + i, String(i));
    for (const client of clients) assert.equal((await client.getPrefix("/log/")).kvs.length, 12);
  } finally {
    clients.forEach((client) => client.close());
    await Promise.allSettled(servers.map((server) => server.close()));
    await rm(directory, { recursive: true, force: true });
  }
});

test("membership health includes recent Raft acknowledgements", () => {
  const now = Date.now();
  const members = ["1", "2"].map((id) => ({ id, name: id, peerUrls: ["http://peer" + id + ":2380"], clientUrls: [], learner: false }));
  const raft = Object.assign(Object.create(Raft.prototype), {
    id: "1", role: "leader", config: { members }, strictReconfigCheck: true, electionMax: 2000,
    options: { transport: { probe() {} } }, activeSince: new Map([["2", now - 5500]]),
    lastAck: new Map([["2", now]]), peerHealth: new Map([["2", { since: now - 4700, last: now }]]),
  });
  const change = { kind: "add", member: { ...members[0], id: "3", learner: true } };
  assert.doesNotThrow(() => raft.checkReconfiguration(change));
  const health = raft.peerHealth.get("2");
  raft.peerHealth.delete("2");
  assert.throws(() => raft.checkReconfiguration(change), { status: 14 });
  raft.peerHealth.set("2", health);
  raft.activeSince.delete("2");
  assert.throws(() => raft.checkReconfiguration(change), { status: 14 });
  raft.activeSince.set("2", now - 5500);
  raft.role = "follower";
  assert.throws(() => raft.checkReconfiguration(change), { status: 14 });
  raft.peerHealth.get("2").since = now - 5500;
  assert.doesNotThrow(() => raft.checkReconfiguration(change));
  raft.role = "leader";
  raft.peerHealth.clear();
  raft.lastAck.set("2", now - 3000);
  assert.throws(() => raft.checkReconfiguration(change), { status: 14 });
  raft.recordAck({ ...members[1], peerUrls: ["http://old:2380"] });
  assert.equal(raft.lastAck.get("2"), now - 3000);
  raft.recordAck(members[1]);
  assert.ok(raft.activeSince.get("2") >= now);
});

test("replication sends a newer commit after an in-flight append", async () => {
  const member = { id: "2", name: "learner", peerUrls: ["http://peer2:2380"], clientUrls: [], learner: true };
  const commits = [];
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const raft = Object.assign(Object.create(Raft.prototype), {
    id: "1", role: "leader", config: { members: [member] }, hard: { term: 1, commitIndex: 0 },
    entries: [{ index: 1, term: 1 }], logBase: 0, logBaseTerm: 0, electionMax: 2000,
    next: new Map([["2", 2]]), matched: new Map(), replicating: new Set(),
    activeSince: new Map(), lastAck: new Map(), advanceCommit() {},
    options: { transport: { async append(_member, request) {
      commits.push(request.commitIndex);
      if (commits.length === 1) await gate;
      return { term: 1, success: true, nextIndex: 2 };
    } } },
  });
  const replication = raft.replicate(member);
  raft.hard.commitIndex = 1;
  release();
  await replication;
  assert.deepEqual(commits, [0, 1]);
});

test("advancing the commit index immediately notifies peers", () => {
  const members = ["1", "2"].map((id) => ({ id, learner: false }));
  let persisted = 0, applied = 0, notified = 0;
  const raft = Object.assign(Object.create(Raft.prototype), {
    id: "1", role: "leader", config: { members }, hard: { term: 1, commitIndex: 0 },
    entries: [{ index: 1, term: 1 }], logBase: 0, logBaseTerm: 0,
    matched: new Map([["1", 1], ["2", 1]]),
    storage: { hardState() { persisted++; } },
    applyCommitted() { applied++; }, replicateAll() { notified++; },
  });
  raft.advanceCommit();
  assert.equal(raft.hard.commitIndex, 1);
  assert.deepEqual([persisted, applied, notified], [1, 1, 1]);
});

for (const peerProtocol of ["etcd", "native"]) {
  test(`strict membership checks peer health on every ${peerProtocol} member`, { timeout: 45000 }, async () => {
    const directory = await mkdtemp(join(tmpdir(), "etcd-peer-health-"));
    const allocated = (await ports(7)).map(url), peers = allocated.slice(0, 3), endpoints = allocated.slice(3, 6);
    const initialCluster = Object.fromEntries(peers.map((peer, i) => ["n" + i, peer]));
    const peerSecret = randomBytes(32);
    const options = peers.map((peer, i) => ({ name: "n" + i, dataDir: join(directory, "n" + i),
      listenPeerUrl: peer, listenClientUrls: [endpoints[i]], initialCluster, peerProtocol, peerSecret }));
    const servers = options.map((option) => createEtcdServer(option));
    const clients = endpoints.map((endpoint) => new EtcdClient({ endpoints: [endpoint], timeoutMs: 5000 }));
    try {
      await Promise.all(servers.map((server) => server.start()));
      await Promise.all(servers.map((server) => retry(() => server.waitForReady())));
      const leader = servers.findIndex((server) => server.status().role === "leader");
      assert.notEqual(leader, -1);
      const stopped = (leader + 1) % 3, follower = (leader + 2) % 3;
      const add = () => clients[follower].cluster.add([allocated[6]], true);
      const healthy = await retry(add, 15000);
      await clients[follower].cluster.remove(healthy.member.ID);
      await servers[stopped].close();
      await delay(1500);
      for (const index of [leader, follower]) {
        await assert.rejects(clients[index].cluster.add([allocated[6]], true), {
          status: 14, message: "etcdserver: unhealthy cluster",
        });
      }
      servers[stopped] = createEtcdServer(options[stopped]);
      await servers[stopped].start();
      await retry(() => servers[stopped].waitForReady());
      assert.equal((await retry(add, 15000)).member.isLearner, true);
    } finally {
      clients.forEach((client) => client.close());
      await Promise.allSettled(servers.map((server) => server.close()));
      await rm(directory, { recursive: true, force: true });
    }
  });
}

test("concurrent member announcements preserve membership and other attributes", { timeout: 30000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-announcement-test-"));
  const allocated = (await ports(7)).map(url);
  const peers = allocated.slice(0, 3), endpoints = allocated.slice(3, 6), learnerPeer = allocated[6];
  const initialCluster = Object.fromEntries(peers.map((peer, i) => ["n" + i, peer]));
  const servers = peers.map((peer, i) => createEtcdServer({ name: "n" + i, dataDir: join(directory, "n" + i),
    listenPeerUrl: peer, listenClientUrls: [endpoints[i]], initialCluster, strictReconfigCheck: false }));
  try {
    await Promise.all(servers.map((server) => server.start()));
    await Promise.all(servers.map((server) => retry(() => server.waitForReady())));
    const leader = servers.find((server) => server.status().role === "leader").raft;
    await retry(async () => assert.ok(leader.configuration.members.every((member) => member.clientUrls.length)));
    const [first, second] = leader.configuration.members;
    const learner = { id: memberId([learnerPeer]), name: "", peerUrls: [learnerPeer], clientUrls: [], learner: true };
    await Promise.all([
      leader.accept({ kind: "announce", member: { ...first, clientUrls: [...first.clientUrls, "http://127.0.0.1:10001"] } }),
      leader.accept({ kind: "membership", change: { kind: "add", member: learner } }),
      leader.accept({ kind: "announce", member: { ...second, clientUrls: [...second.clientUrls, "http://127.0.0.1:10002"] } }),
    ]);
    for (const server of servers) await retry(async () => {
      const members = server.raft.configuration.members;
      assert.ok(members.some((member) => member.id === learner.id && member.learner));
      assert.equal(members.find((member) => member.id === first.id)?.clientUrls.length, 2);
      assert.equal(members.find((member) => member.id === second.id)?.clientUrls.length, 2);
    });
  } finally {
    await Promise.allSettled(servers.map((server) => server.close()));
    await rm(directory, { recursive: true, force: true });
  }
});

test("removing the leader from a two-voter cluster leaves the survivor available", { timeout: 20000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-leader-removal-"));
  const [aPeer, bPeer, aClient, bClient] = (await ports(4)).map(url);
  const initialCluster = { a: aPeer, b: bPeer };
  const servers = [aPeer, bPeer].map((peer, i) => createEtcdServer({
    name: i ? "b" : "a", dataDir: join(directory, String(i)), listenPeerUrl: peer,
    listenClientUrls: [i ? bClient : aClient], initialCluster, strictReconfigCheck: false,
    heartbeatMs: 50, electionMinMs: 400, electionMaxMs: 800, requestTimeoutMs: 3000,
  }));
  const clients = [aClient, bClient].map((endpoint) => new EtcdClient({ endpoints: [endpoint], timeoutMs: 5000 }));
  try {
    await Promise.all(servers.map((server) => server.start()));
    await Promise.all(servers.map((server) => retry(() => server.waitForReady())));
    const leader = servers.findIndex((server) => server.status().role === "leader");
    assert.notEqual(leader, -1);
    const survivor = 1 - leader;
    const removed = servers[leader].status().memberId;
    const result = await clients[survivor].cluster.remove(removed);
    assert.equal(result.members.length, 1);
    await servers[leader].close();
    await retry(() => clients[survivor].put("/after-removal", "ready"), 8000);
    assert.equal((await clients[survivor].get("/after-removal")).toString(), "ready");
  } finally {
    clients.forEach((client) => client.close());
    await Promise.allSettled(servers.map((server) => server.close()));
    await rm(directory, { recursive: true, force: true });
  }
});

test("peer listeners share a member and use alternate advertised URLs", { timeout: 30000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-peer-listeners-test-"));
  const [aClient, bClient, aListen, aAlternate, bPeer, unavailable] = (await ports(6)).map(url);
  const initialCluster = { a: [unavailable, aAlternate], b: bPeer };
  const servers = [
    createEtcdServer({ name: "a", dataDir: join(directory, "a"), listenClientUrls: [aClient],
      listenPeerUrls: [aListen, aAlternate], initialCluster }),
    createEtcdServer({ name: "b", dataDir: join(directory, "b"), listenClientUrls: [bClient],
      listenPeerUrls: [bPeer], initialCluster }),
  ];
  const clients = [aClient, bClient].map((endpoint) => new EtcdClient({ endpoints: [endpoint] }));
  try {
    await Promise.all(servers.map((server) => server.start()));
    await Promise.all(servers.map((server) => retry(() => server.waitForReady())));
    const responses = await Promise.all([aListen, aAlternate].map(async (address) => {
      const response = await fetch(address + "/members");
      assert.equal(response.status, 200);
      return response.json();
    }));
    assert.deepEqual(responses[0], responses[1]);
    await clients[0].put("/alternate", "value");
    assert.equal((await clients[1].get("/alternate")).toString(), "value");
  } finally {
    clients.forEach((client) => client.close());
    await Promise.allSettled(servers.map((server) => server.close()));
    await rm(directory, { recursive: true, force: true });
  }
});

test("leader requirements apply to unary and streaming requests", { timeout: 15000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-leader-metadata-test-"));
  const [clientPort, peerPort] = await ports(2), endpoint = url(clientPort);
  const server = createEtcdServer({ name: "a", dataDir: directory, listenClientUrls: [endpoint], listenPeerUrl: url(peerPort) });
  const client = new grpc.Client(new URL(endpoint).host, grpc.credentials.createInsecure());
  const metadata = new grpc.Metadata();
  metadata.set("hasleader", "true");
  try {
    await server.start();
    await server.waitForReady();
    server.raft.stepDown(server.raft.currentTerm);
    clearTimeout(server.raft.electionTimer);
    const range = method("KV", "Range"), watch = method("Watch", "Watch");
    const read = (headers) => new Promise((resolve, reject) => client.makeUnaryRequest(range.path,
      range.requestSerialize, range.responseDeserialize, { key: Buffer.from("/key"), serializable: true }, headers,
      { deadline: Date.now() + 4000 }, (error, value) => error ? reject(error) : resolve(value)));
    assert.equal((await read(new grpc.Metadata())).count ?? "0", "0");
    await assert.rejects(read(metadata), { code: grpc.status.UNAVAILABLE, details: "etcdserver: no leader" });
    const watchWith = (headers) => client.makeBidiStreamRequest(watch.path, watch.requestSerialize,
      watch.responseDeserialize, headers, { deadline: Date.now() + 4000 });
    const required = watchWith(metadata);
    await assert.rejects(new Promise((resolve, reject) => { required.on("error", reject); required.on("data", resolve);
      required.write({ create_request: { key: Buffer.from("/key") } }); }), { code: grpc.status.UNAVAILABLE });
    const optional = watchWith(new grpc.Metadata());
    try {
      const created = new Promise((resolve, reject) => { optional.once("data", resolve); optional.once("error", reject); });
      optional.write({ create_request: { key: Buffer.from("/key") } });
      assert.equal((await created).created, true);
    } finally { optional.cancel(); }
  } finally { client.close(); await server.close(); await rm(directory, { recursive: true, force: true }); }
});
