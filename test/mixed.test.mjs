import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { generateKeyPairSync, randomBytes } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { request as httpRequest } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { EtcdClient } from "../dist/index.js";
import { createEtcdServer } from "../dist/server/index.js";
import { EtcdPeerTransport } from "../dist/raft/etcd-peer.js";
import { importEtcdSnapshot } from "../dist/storage/import.js";
import { ports, retry, url } from "./support.mjs";

const binary = process.env.ETCD_REFERENCE_BINARY;
if (!binary) throw new Error("Set ETCD_REFERENCE_BINARY to the etcd v3.7.0 server binary");

for (const removed of [0, 1]) {
  test(`a mixed cluster survives removal of its ${removed ? "TypeScript" : "upstream"} leader`, { timeout: 60000 },
    () => mixed(1, 1, async ({ clients, servers, stopGo }) => {
      const survivor = 1 - removed;
      const statuses = await Promise.all(clients.map((client) => client.maintenance.status()));
      const target = statuses[removed].header.member_id;
      const current = statuses.findIndex((status) => status.header.member_id === status.leader);
      if (current !== removed) await clients[current].maintenance.moveLeader(target);
      await retry(async () => assert.equal((await clients[survivor].maintenance.status()).leader, target));
      // Strict reconfiguration requires a continuously healthy peer interval.
      await new Promise((resolve) => setTimeout(resolve, 5500));
      const result = await clients[survivor].cluster.remove(target);
      assert.equal(result.members.length, 1);
      if (removed) await servers[0].close(); else await stopGo(0);
      await retry(() => clients[survivor].put("/after-removal", "ready"));
      assert.equal((await clients[survivor].get("/after-removal")).toString(), "ready");
    }));
}

async function mixed(goCount, tsCount, action, snapshotCatchupEntries = 5000, tsOptions = {}, goArgs = []) {
  const directory = await mkdtemp(join(tmpdir(), "etcd-mixed-test-"));
  const count = goCount + tsCount, allocated = await ports(count * 2);
  const endpoints = allocated.slice(0, count).map(url), peers = allocated.slice(count).map(url);
  const initialCluster = Object.fromEntries(peers.map((peer, i) => ["n" + i, peer]));
  const cluster = Object.entries(initialCluster).map(([name, peer]) => `${name}=${peer}`).join(",");
  const token = randomBytes(12).toString("hex"), processes = [], servers = [], clients = [], logs = [], events = [];
  const startGo = (i) => {
      const child = spawn(binary, ["--name", "n" + i, "--data-dir", join(directory, "data" + i),
        "--listen-client-urls", endpoints[i], "--advertise-client-urls", endpoints[i], "--listen-peer-urls", peers[i],
        "--initial-advertise-peer-urls", peers[i], "--initial-cluster", cluster, "--initial-cluster-token", token,
        "--snapshot-count", "5", "--snapshot-catchup-entries", "1", "--log-level", process.env.ETCD_TEST_TRACE ? "warn" : "error",
        ...goArgs], { stdio: ["ignore", "ignore", "pipe"],
        env: Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith("ETCD_"))) });
      logs[i] = "";
      child.stderr.on("data", (chunk) => { logs[i] = (logs[i] + chunk).slice(-12000); });
      child.on("error", (error) => { logs[i] += error.message; });
      processes[i] = child;
  };
  const startTs = async (i) => {
      const server = createEtcdServer({ name: "n" + i, dataDir: join(directory, "data" + i),
        listenPeerUrl: peers[i], listenClientUrls: [endpoints[i]], initialCluster, clusterToken: token, snapshotCount: 4, snapshotCatchupEntries,
        ...tsOptions,
        log: (event, fields) => {
          events.push({ i, event, ...fields });
          if (process.env.ETCD_TEST_TRACE) logs[i] = (logs[i] ?? "") + event + " " + JSON.stringify(fields) + "\n";
        } });
      servers[i - goCount] = server;
      if (process.env.ETCD_PEER_DIAGNOSTICS) {
        const peer = server.peers[0].transport;
        const record = (event, fields = {}) => events.push({ diagnostic: true, at: Date.now(), i, event, ...fields });
        for (const name of ["append", "snapshot"]) {
          const original = peer[name].bind(peer);
          peer[name] = async (member, request) => {
            record(name + ".start", { member: member.id, previous: request.previousIndex, index: request.snapshot?.index,
              entries: request.entries?.length });
            try { const result = await original(member, request); record(name + ".done", { member: member.id, result }); return result; }
            catch (error) { record(name + ".error", { member: member.id, error: error.message }); throw error; }
          };
        }
        const post = peer.postData.bind(peer);
        peer.postData = async (id, path, ...args) => {
          try { const result = await post(id, path, ...args); if (path === "/raft/snapshot") record("post.done", { member: id }); return result; }
          catch (error) { if (path === "/raft/snapshot") record("post.error", { member: id, error: error.message }); throw error; }
        };
        const receive = peer.receive.bind(peer);
        peer.receive = (message, ...args) => {
          record("receive", { type: message.type, from: message.from, term: message.term, index: message.index,
            reject: message.reject, hint: message.rejectHint });
          return receive(message, ...args);
        };
        const open = peer.openReader.bind(peer);
        peer.openReader = (member) => {
          const before = peer.readers.get(member.id);
          const result = open(member), reader = peer.readers.get(member.id);
          if (reader && reader !== before) {
            record("reader.open", { member: member.id });
            reader.request.on("response", (response) => record("reader.response", { member: member.id, status: response.statusCode }));
            reader.request.on("error", (error) => record("reader.error", { member: member.id, error: error.message }));
            reader.request.on("close", () => record("reader.close", { member: member.id }));
          }
          return result;
        };
        const attach = peer.attachStream.bind(peer);
        peer.attachStream = (id, response, app) => {
          record("stream.attach", { member: id, app });
          response.once("close", () => record("stream.close", { member: id, app }));
          return attach(id, response, app);
        };
      }
      await server.start();
  };
  const stopGo = async (i) => {
    const child = processes[i];
    if (child.exitCode !== null || child.signalCode !== null) return;
    const exit = new Promise((resolve) => child.once("exit", resolve));
    child.kill("SIGTERM");
    const timer = setTimeout(() => child.kill("SIGKILL"), 5000);
    timer.unref(); await exit; clearTimeout(timer);
  };
  try {
    for (let i = 0; i < goCount; i++) startGo(i);
    for (let i = goCount; i < count; i++) await startTs(i);
    for (const endpoint of endpoints) clients.push(new EtcdClient({ endpoints: [endpoint], timeoutMs: 15000, connectTimeoutMs: 400 }));
    await retry(async () => { await Promise.all(clients.map((c) => c.get("/__ready"))); }, 20000);
    return await action({ clients, servers, processes, endpoints, peers, directory, events, startGo, startTs, stopGo });
  } catch (error) {
    if (process.env.ETCD_PEER_DIAGNOSTICS) await writeFile("/tmp/etcd-peer-diagnostics.json", JSON.stringify({ error: error.stack, events }));
    const snapshots = events.filter((e) => e.event.startsWith("raft.snapshot")).slice(-12);
    const peerErrors = events.filter((e) => e.event === "raft.peer_unavailable").slice(-8);
    throw new Error("Mixed cluster failed. " + JSON.stringify({
      statuses: servers.map((s) => s.status()), snapshots, peerErrors,
      processes: processes.map((p) => ({ exitCode: p.exitCode, signalCode: p.signalCode })),
      logs: logs.map((log) => log?.slice(-1800)),
    }), { cause: error });
  } finally {
    for (const client of clients) client.close();
    await Promise.all(servers.map((server) => server.close()));
    await Promise.all(processes.map((_child, i) => stopGo(i)));
    await rm(directory, { recursive: true, force: true });
  }
}

test("upstream and TypeScript members replicate writes and transfer leadership", { timeout: 60000 }, () => mixed(2, 1, async ({ clients, servers }) => {
  for (let i = 0; i < clients.length; i++) await clients[i].put("/member/" + i, "value" + i);
  for (const client of clients) {
    const values = await client.getPrefix("/member/");
    assert.equal(values.kvs.length, 3);
  }
  const statuses = await Promise.all(clients.map((c) => c.maintenance.status()));
  const leader = statuses.findIndex((s) => s.header.member_id === s.leader);
  const target = servers[0].status().memberId;
  if (statuses[leader].leader !== target) await clients[leader].maintenance.moveLeader(target);
  await retry(async () => assert.equal(servers[0].status().leaderId, target));
  await clients[0].put("/after-transfer", "ok");
  assert.equal((await clients[2].get("/after-transfer")).toString(), "ok");
  await clients[2].maintenance.moveLeader(statuses[0].header.member_id);
  await retry(async () => assert.equal((await clients[0].maintenance.status()).leader, statuses[0].header.member_id));
}));

test("initial integrity checks compare upstream hashes and reject an altered backend", { timeout: 90000 }, () =>
  mixed(2, 1, async ({ clients, servers, peers, directory, startTs }) => {
    const value = "integrity-value-for-comparison";
    const revision = (await clients[2].put("/integrity", value)).header.revision;
    await clients[0].get("/integrity");
    const expected = await clients[2].maintenance.hash(revision);
    const status = servers[0].status();
    const transport = new EtcdPeerTransport(status.clusterId, status.memberId, new URL(peers[2]));
    const members = (await clients[0].cluster.list()).members;
    const upstream = members.find((member) => member.peerURLs.includes(peers[0]));
    const remote = await transport.peerHash({ id: upstream.ID, peerUrls: upstream.peerURLs }, BigInt(revision));
    assert.equal(remote.hash, expected.hash);
    assert.equal(remote.hash_revision, revision);
    await servers[0].close();
    const path = join(directory, "data2", "member", "snap", "db");
    const original = await readFile(path), changed = Buffer.from(original), offset = changed.indexOf(value);
    assert.ok(offset >= 0);
    changed[offset] ^= 1;
    try {
      await writeFile(path, changed);
      await assert.rejects(startTs(2), /found data inconsistency with peers/);
    } finally { await writeFile(path, original); }
    await startTs(2);
    await retry(async () => assert.equal((await clients[2].get("/integrity")).toString(), value));
  }, 5000, { featureGates: { InitialCorruptCheck: true } }));

test("membership changes and rejections are shared with upstream", { timeout: 60000 }, () => mixed(1, 1, async ({
  clients, servers, peers,
}) => {
  const [first, second] = (await ports(2)).map(url);
  const members = (await clients[0].cluster.list()).members;
  const goId = members.find((member) => member.peerURLs.includes(peers[0])).ID;
  const tsId = servers[0].status().memberId;
  const status = await clients[0].maintenance.status();
  if (status.leader !== tsId) await clients[0].maintenance.moveLeader(tsId);
  await retry(async () => assert.equal(servers[0].status().role, "leader"));
  await assert.rejects(clients[0].cluster.update(goId, [peers[1]]), {
    code: 9, message: "etcdserver: Peer URLs already exists",
  });
  const learner = await clients[0].cluster.add([first], true);
  await assert.rejects(clients[0].cluster.add([second], true), {
    code: 9, message: "etcdserver: too many learner members in cluster",
  });
  await clients[1].cluster.update(tsId, [peers[1]]);
  await clients[1].maintenance.moveLeader(goId);
  await retry(async () => assert.equal((await clients[0].maintenance.status()).leader, goId));
  await assert.rejects(clients[1].cluster.promote("123"), { code: 5, message: "etcdserver: member not found" });
  await assert.rejects(clients[1].cluster.promote(goId), { code: 9, message: "etcdserver: can only promote a learner member" });
  await assert.rejects(clients[1].cluster.promote(learner.member.ID), {
    code: 9, message: "etcdserver: can only promote a learner member which is in sync with leader",
  });
  await clients[0].cluster.remove(learner.member.ID);
  await clients[1].cluster.update(tsId, [peers[1]]);
  await clients[1].put("/membership/replicated", "ok");
  assert.equal((await clients[0].get("/membership/replicated")).toString(), "ok");
}, 5000, { strictReconfigCheck: false }, ["--strict-reconfig-check=false"]));

test("strict reconfiguration protects quorum and permits removal of a stopped member", { timeout: 60000 }, () =>
  mixed(2, 1, async ({ clients, servers, peers, stopGo }) => {
    const tsId = servers[0].status().memberId;
    const status = await clients[0].maintenance.status();
    const leader = (await Promise.all(clients.map((client) => client.maintenance.status())))
      .findIndex((item) => item.header.member_id === status.leader);
    if (status.leader !== tsId) await clients[leader].maintenance.moveLeader(tsId);
    await retry(async () => assert.equal(servers[0].status().role, "leader"));
    const members = (await clients[2].cluster.list()).members;
    const stoppedId = members.find((member) => member.peerURLs.includes(peers[1])).ID;
    const [first, second] = (await ports(2)).map(url);
    await new Promise((resolve) => setTimeout(resolve, 5500));
    const learner = await retry(() => clients[2].cluster.add([first], true), 20000);
    await clients[2].cluster.remove(learner.member.ID);
    await stopGo(1);
    await new Promise((resolve) => setTimeout(resolve, 2500));
    await assert.rejects(clients[2].cluster.add([second], true), { code: 14, message: "etcdserver: unhealthy cluster" });
    await clients[2].cluster.remove(stoppedId);
    await clients[2].put("/membership/quorum", "healthy");
    assert.equal((await clients[0].get("/membership/quorum")).toString(), "healthy");
  }));

test("upstream snapshots catch up a TypeScript follower", { timeout: 60000 }, () => mixed(2, 1, async ({
  clients, servers, events, startTs,
}) => {
  const statuses = await Promise.all(clients.map((c) => c.maintenance.status()));
  const leader = statuses.findIndex((s) => s.header.member_id === s.leader);
  if (leader === 2) {
    await clients[leader].maintenance.moveLeader(statuses[0].header.member_id);
    await retry(async () => assert.equal((await clients[0].maintenance.status()).leader, statuses[0].header.member_id));
  }
  await servers[0].close();
  for (let i = 0; i < 30; i++) await retry(() => clients[0].put("/catchup/" + i, "value"));
  await startTs(2);
  await retry(async () => assert.equal((await clients[2].getPrefix("/catchup/")).kvs.length, 30), 20000);
  assert.ok(events.some((e) => e.i === 2 && e.event === "raft.snapshot_received"));
}, 1));

test("TypeScript snapshots catch up an upstream follower", { timeout: 60000 }, () => mixed(1, 2, async ({
  clients, servers, events, startGo, stopGo,
}) => {
  const target = servers[0].status().memberId;
  const statuses = await Promise.all(clients.map((c) => c.maintenance.status()));
  const leader = statuses.findIndex((s) => s.header.member_id === s.leader);
  if (statuses[leader].leader !== target) await clients[leader].maintenance.moveLeader(target);
  await retry(async () => assert.equal(servers[0].status().role, "leader"));
  await stopGo(0);
  for (let i = 0; i < 30; i++) await retry(() => clients[1].put("/catchup/" + i, "value"));
  startGo(0);
  await retry(async () => assert.equal((await clients[0].getPrefix("/catchup/")).kvs.length, 30), 20000);
  assert.ok(events.some((e) => e.i === 1 && e.event === "raft.snapshot_sent"));
}, 1));

test("upstream and TypeScript members share authentication tokens and lease renewals", { timeout: 120000 }, () => mixed(2, 1, async ({
  clients, servers, endpoints,
}) => {
  let step = "bootstrap";
  try {
  await clients[0].auth.addUser("root", "root-password");
  await clients[0].auth.grantRole("root", "root");
  await clients[0].auth.enable();
  step = "upstream authentication";
  const goToken = (await clients[0].auth.authenticate("root", "root-password")).token;
  step = "TypeScript authentication";
  const tsToken = (await clients[2].auth.authenticate("root", "root-password")).token;
  const authenticated = [];
  try {
    for (const token of [goToken, tsToken]) for (const endpoint of endpoints) {
      authenticated.push(new EtcdClient({ endpoints: [endpoint], token, timeoutMs: 15000 }));
    }
    for (const [i, client] of authenticated.entries()) {
      step = "shared token endpoint " + i;
      await client.put("/auth/" + i, "ok");
    }
    step = "lease renewal";
    const lease = await authenticated[0].grantLease(60);
    const statuses = await Promise.all(authenticated.slice(0, 3).map((c) => c.maintenance.status()));
    const leader = statuses.findIndex((s) => s.header.member_id === s.leader);
    let goLeader = leader;
    if (leader === 2) {
      await authenticated[leader].maintenance.moveLeader(statuses[0].header.member_id);
      await retry(async () => assert.equal(servers[0].status().leaderId, statuses[0].header.member_id));
      goLeader = 0;
    }
    assert.ok(Number(await authenticated[2].keepAliveOnce(lease.id)) > 0);
    await authenticated[goLeader].maintenance.moveLeader(servers[0].status().memberId);
    await retry(async () => assert.equal(servers[0].status().role, "leader"));
    assert.ok(Number(await authenticated[0].keepAliveOnce(lease.id)) > 0);
    await authenticated[2].revokeLease(lease.id);
  } finally { for (const client of authenticated) client.close(); }
  } catch (error) { throw new Error("Failed at " + step, { cause: error }); }
}));

test("downgrade state is shared with upstream members", { timeout: 60000 }, () => mixed(2, 1, async ({ clients, peers }) => {
  await retry(async () => assert.equal((await (await fetch(peers[0] + "/version")).json()).etcdcluster, "3.7.0"));
  await clients[2].rpc("Maintenance", "Downgrade", { action: "ENABLE", version: "3.6" });
  await retry(async () => assert.equal((await clients[0].maintenance.status()).downgradeInfo.targetVersion, "3.6.0"));
  await clients[0].rpc("Maintenance", "Downgrade", { action: "CANCEL" });
  await retry(async () => assert.equal((await clients[2].maintenance.status()).downgradeInfo.enabled, false));
}));

test("upstream and TypeScript members exchange signed JWT tokens", { timeout: 120000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-jwt-test-"));
  const privateKey = join(directory, "private.pem"), publicKey = join(directory, "public.pem");
  const pair = generateKeyPairSync("rsa", { modulusLength: 2048,
    privateKeyEncoding: { type: "pkcs8", format: "pem" }, publicKeyEncoding: { type: "spki", format: "pem" } });
  try {
    await Promise.all([writeFile(privateKey, pair.privateKey, { mode: 0o600 }), writeFile(publicKey, pair.publicKey)]);
    await mixed(1, 1, async ({ clients, endpoints }) => {
      await clients[0].auth.addUser("root", "root-password");
      await clients[0].auth.grantRole("root", "root");
      await clients[0].auth.enable();
      const tokens = [(await clients[0].auth.authenticate("root", "root-password")).token,
        (await clients[1].auth.authenticate("root", "root-password")).token];
      const authenticated = tokens.flatMap((token) => endpoints.map((endpoint) => new EtcdClient({ endpoints: [endpoint], token })));
      try {
        for (const [i, client] of authenticated.entries()) await client.put("/jwt/" + i, "ok");
        await authenticated[0].auth.addRole("new-role");
        for (const client of authenticated) await assert.rejects(client.put("/jwt/stale", "no"), /revision of auth store is old/);
      } finally { for (const client of authenticated) client.close(); }
    }, 5000, { authToken: { type: "jwt", signMethod: "RS256", privateKey: Buffer.from(pair.privateKey),
      publicKey: Buffer.from(pair.publicKey) } },
    ["--auth-token", `jwt,sign-method=RS256,priv-key=${privateKey},pub-key=${publicKey},ttl=5m`]);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("peer hash requests match upstream revision and error responses", { timeout: 60000 }, () => mixed(1, 1, async ({
  clients, peers,
}) => {
  const requestHash = (peer, revision, cluster) => new Promise((resolve, reject) => {
    const data = JSON.stringify({ revision });
    const request = httpRequest(peer + "/members/hashkv", { method: "GET", headers: {
      "content-type": "application/json", "content-length": Buffer.byteLength(data),
      ...(cluster ? { "x-etcd-cluster-id": cluster } : {}),
    } }, (response) => {
      const chunks = [];
      response.on("data", (chunk) => chunks.push(chunk));
      response.on("end", () => resolve({ status: response.statusCode, body: Buffer.concat(chunks).toString() }));
    });
    request.on("error", reject);
    request.end(data);
  });
  const first = await clients[0].put("/hash/first", "one");
  await clients[1].put("/hash/second", "two");
  await clients[1].get("/hash/second");
  for (const peer of peers) {
    const probe = await (await fetch(peer + "/raft/probing")).json();
    assert.equal(probe.OK, true);
    assert.ok(Number.isFinite(Date.parse(probe.Now)));
  }
  for (const revision of [0, Number(first.header.revision)]) {
    const responses = await Promise.all(peers.map((peer) => requestHash(peer, revision)));
    assert.deepEqual(responses.map((response) => response.status), [200, 200]);
    assert.deepEqual(JSON.parse(responses[0].body), JSON.parse(responses[1].body));
  }
  assert.deepEqual((await Promise.all(peers.map((peer) => requestHash(peer, 999999)))).map((r) => r.status), [400, 400]);
  assert.deepEqual((await Promise.all(peers.map((peer) => requestHash(peer, 0, "bad")))).map((r) => r.status), [412, 412]);
}));

test("lease checkpoints and renewals are shared with upstream members", { timeout: 60000 }, () => mixed(1, 1, async ({ clients, servers }) => {
  const statuses = await Promise.all(clients.map((client) => client.maintenance.status()));
  const leader = statuses.findIndex((status) => status.header.member_id === status.leader);
  if (leader !== 1) await clients[leader].maintenance.moveLeader(servers[0].status().memberId);
  await retry(async () => assert.equal(servers[0].status().role, "leader"));
  const lease = await clients[0].grantLease(15, "123");
  const checkpoint = async () => {
    const chunks = [];
    for await (const chunk of clients[0].maintenance.snapshot()) chunks.push(chunk.blob);
    return importEtcdSnapshot(Buffer.concat(chunks).subarray(0, -32)).leases.leases.find((item) => item.id === lease.id)?.checkpoint;
  };
  await retry(async () => assert.ok(await checkpoint()), 8000);
  assert.equal(await clients[0].keepAliveOnce(lease.id), "15");
  assert.equal(servers[0].raft.state.leases.get(BigInt(lease.id))?.checkpoint, undefined);
}, 5000, { leaseCheckpoint: true, leaseCheckpointIntervalMs: 2000 }));
