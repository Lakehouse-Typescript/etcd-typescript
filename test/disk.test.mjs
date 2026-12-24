import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { closeSync, existsSync, ftruncateSync, openSync, readFileSync, readSync, readdirSync, writeSync } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { EtcdClient } from "../dist/index.js";
import { createEtcdServer, restoreSnapshot } from "../dist/server/index.js";
import { BoltReader } from "../dist/storage/bolt.js";
import { native, ports, retry, url } from "./support.mjs";

function appendIncompleteWalRecord(dataDir) {
  const directory = join(dataDir, "member", "wal");
  const name = readdirSync(directory).filter((file) => /^[0-9a-f]{16}-[0-9a-f]{16}\.wal$/.test(file)).sort().at(-1);
  assert.ok(name);
  const fd = openSync(join(directory, name), "r+");
  try {
    const header = Buffer.alloc(8);
    let offset = 0;
    while (readSync(fd, header, 0, 8, offset) === 8) {
      const frame = header.readBigUInt64LE();
      if (!frame) break;
      offset += 8 + Number(frame & 0x00ffffffffffffffn) + (Number(frame >> 56n) & 7);
    }
    ftruncateSync(fd, offset);
    header.writeBigUInt64LE(64n);
    writeSync(fd, Buffer.concat([header, Buffer.from([1, 2, 3])]), 0, 11, offset);
  } finally { closeSync(fd); }
  return join(directory, name + ".broken");
}

for (const dedicatedWal of [false, true]) test("upstream and TypeScript replay each other's uncheckpointed " +
  (dedicatedWal ? "dedicated WAL" : "WAL") + " after a crash", { timeout: 120000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-crash-handoff-")), dataDir = join(directory, "data");
  const walDir = join(directory, "wal");
  const [clientPort, peerPort] = await ports(2), endpoint = url(clientPort), peer = url(peerPort);
  const token = randomBytes(12).toString("hex");
  const args = ["--name", "crash", "--data-dir", dataDir, "--listen-client-urls", endpoint,
    "--advertise-client-urls", endpoint, "--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer,
    "--initial-cluster", "crash=" + peer, "--initial-cluster-token", token, ...(dedicatedWal ? ["--wal-dir", walDir] : [])];
  const client = new EtcdClient({ endpoints: [endpoint], timeoutMs: 15000, connectTimeoutMs: 250 });
  let child, log = "";
  const start = async (upstream) => {
    log = "";
    const command = upstream ? process.env.ETCD_REFERENCE_BINARY : process.execPath;
    const cli = fileURLToPath(new URL("../bin/etcd-ts.js", import.meta.url));
    child = spawn(command, upstream ? [...args, "--backend-batch-interval", "60s", "--backend-batch-limit", "10000", "--log-level", "error"]
      : [cli, ...args, "--backend-batch-interval", "60s", "--backend-batch-limit", "10000"], { stdio: ["ignore", "ignore", "pipe"],
      env: Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith("ETCD_"))) });
    child.stderr.on("data", (chunk) => { log = (log + chunk).slice(-16000); });
    child.on("error", (error) => { log += error.message; });
    await retry(async () => {
      if (child.exitCode !== null || child.signalCode !== null) throw new Error(log || "Server exited");
      await client.get("/ready", { timeoutMs: 1500 });
    }, 45000);
  };
  const crash = async () => {
    if (!child || child.exitCode !== null || child.signalCode !== null) return;
    const exited = once(child, "exit");
    child.kill("SIGKILL");
    await exited;
  };
  const checkpointIndex = () => {
    const backend = new BoltReader(readFileSync(join(dataDir, "member", "snap", "db")));
    return backend.bucket("meta").find(({ key }) => key.toString() === "consistent_index").value.readBigUInt64BE();
  };
  try {
    await start(false);
    if (dedicatedWal) {
      assert.ok(existsSync(walDir));
      assert.equal(existsSync(join(dataDir, "member", "wal")), false);
    }
    for (let i = 0; i < 8; i++) await client.put("/ts-crash/" + i, "typescript");
    let applied = BigInt((await client.maintenance.status()).raftAppliedIndex);
    await crash();
    assert.ok(checkpointIndex() < applied, "TypeScript WAL contains uncheckpointed entries");
    await start(true);
    assert.equal((await client.get("/ts-crash/7")).toString(), "typescript");
    for (let i = 0; i < 8; i++) await client.put("/go-crash/" + i, "upstream");
    applied = BigInt((await client.maintenance.status()).raftAppliedIndex);
    await crash();
    assert.ok(checkpointIndex() < applied, "Upstream WAL contains uncheckpointed entries");
    await start(false);
    assert.equal((await client.get("/ts-crash/7")).toString(), "typescript");
    assert.equal((await client.get("/go-crash/7")).toString(), "upstream");
  } catch (error) { throw new Error("Crash handoff failed: " + log, { cause: error }); }
  finally { client.close(); await crash(); await rm(directory, { recursive: true, force: true }); }
});

test("a data directory moves between upstream and TypeScript members", { timeout: 90000 }, async () => {
  const binary = process.env.ETCD_REFERENCE_BINARY;
  if (!binary) throw new Error("Set ETCD_REFERENCE_BINARY to etcd v3.7.0");
  const directory = await mkdtemp(join(tmpdir(), "etcd-disk-test-")), dataDir = join(directory, "data");
  const [clientPort, peerPort] = await ports(2), endpoint = url(clientPort), peer = url(peerPort);
  const clusterToken = randomBytes(12).toString("hex"), initialCluster = { disk: peer };
  const client = new EtcdClient({ endpoints: [endpoint], timeoutMs: 1000, connectTimeoutMs: 250 });
  let child, server, log = "";
  const startGo = async () => {
    log = "";
    child = spawn(binary, ["--name", "disk", "--data-dir", dataDir, "--listen-client-urls", endpoint,
      "--advertise-client-urls", endpoint, "--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer,
      "--initial-cluster", "disk=" + peer, "--initial-cluster-token", clusterToken,
      "--snapshot-count", "5", "--snapshot-catchup-entries", "1", "--log-level", "error"],
    { stdio: ["ignore", "ignore", "pipe"], env: Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith("ETCD_"))) });
    child.stderr.on("data", (chunk) => { log = (log + chunk).slice(-16000); });
    await retry(async () => {
      if (child.exitCode !== null) throw new Error(log || "Upstream server exited");
      await client.get("/ready");
    });
  };
  const stopGo = async () => {
    if (!child || child.exitCode !== null || child.signalCode !== null) return;
    const exit = new Promise((resolve) => child.once("exit", resolve));
    child.kill("SIGTERM");
    const timer = setTimeout(() => child.kill("SIGKILL"), 5000); timer.unref();
    await exit; clearTimeout(timer); child = undefined;
  };
  const startTs = async () => {
    server = createEtcdServer({ name: "disk", dataDir, listenClientUrls: [endpoint], listenPeerUrl: peer,
      initialCluster, clusterToken, snapshotCount: 5, backendBatchLimit: 1 });
    await server.start(); await server.waitForReady();
  };
  const stopTs = async () => { await server?.close(); server = undefined; };
  try {
    await startGo();
    await client.compact("0", true);
    for (let i = 0; i < 12; i++) await client.put("/go/" + i, "go" + i);
    const member = (await client.cluster.list()).members[0];
    await client.cluster.update(member.ID, []);
    await stopGo();
    await startTs();
    await assert.rejects(client.compact("0", true), { status: 11 });
    await assert.rejects(client.txn({ success: [{ request_range: { key: Buffer.from("/go/0"), revision: "-1" } }] }), { status: 11 });
    assert.deepEqual((await client.cluster.list()).members[0].peerURLs, []);
    await client.cluster.update(member.ID, [peer]);
    assert.equal((await client.get("/go/11")).toString(), "go11");
    assert.throws(() => createEtcdServer({ name: "disk", dataDir, listenClientUrls: [endpoint], listenPeerUrl: peer,
      initialCluster, clusterToken }), { code: "DATA_DIR_IN_USE" });
    for (let i = 0; i < 12; i++) await client.put("/ts/" + i, "ts" + i);
    for (let i = 0; i < 4; i++) await client.put("/ts/large", Buffer.alloc(128 * 1024, i));
    const revision = (await client.range({ key: Buffer.from("/ts/large") })).header.revision;
    await client.compact(revision, true);
    const size = await client.maintenance.status();
    assert.ok(BigInt(size.dbSizeInUse) < BigInt(size.dbSize));
    await stopTs();
    // As with etcd, the file is locked until the member stops.
    if (process.env.ETCDUTL_REFERENCE_BINARY) {
      await promisify(execFile)(process.env.ETCDUTL_REFERENCE_BINARY,
        ["snapshot", "status", join(dataDir, "member", "snap", "db"), "--write-out", "json"], { timeout: 10_000 });
    }
    const goBackup = appendIncompleteWalRecord(dataDir);
    await startGo();
    await assert.rejects(client.compact("0", true), { status: 11 });
    assert.ok(readdirSync(join(dataDir, "member", "wal")).includes(goBackup.split("/").at(-1)));
    assert.equal((await client.get("/go/11")).toString(), "go11");
    assert.equal((await client.get("/ts/11")).toString(), "ts11");
    await client.put("/go/returned", "ok");
    await stopGo();
    const tsBackup = appendIncompleteWalRecord(dataDir);
    await startTs();
    assert.ok(readdirSync(join(dataDir, "member", "wal")).includes(tsBackup.split("/").at(-1)));
    assert.equal((await client.get("/go/returned")).toString(), "ok");
  } catch (error) {
    throw new Error("Data directory handoff failed: " + log, { cause: error });
  } finally {
    client.close(); await stopTs(); await stopGo();
    await rm(directory, { recursive: true, force: true });
  }
});

test("a TypeScript restored directory opens with upstream", { timeout: 45000 }, async () => {
  const source = await native(), directory = await mkdtemp(join(tmpdir(), "etcd-restore-handoff-"));
  let child, client, log = "";
  try {
    const first = await source.client.put("/restore/key", "first");
    const original = await source.client.put("/restore/key", "value");
    await source.client.compact(first.header.revision, true);
    await source.client.grantLease(60, 123);
    await source.client.put("/restore/leased", "lease", { lease: 123 });
    const chunks = [];
    for await (const chunk of source.client.maintenance.snapshot()) chunks.push(chunk.blob);
    const [clientPort, peerPort] = await ports(2), endpoint = url(clientPort), peer = url(peerPort);
    const dataDir = join(directory, "data"), walDir = join(directory, "wal"), token = randomBytes(12).toString("hex");
    restoreSnapshot(Buffer.concat(chunks), { dataDir, walDir, name: "restored", listenPeerUrl: peer, clusterToken: token,
      bumpRevision: 100, markCompacted: true });
    child = spawn(process.env.ETCD_REFERENCE_BINARY, ["--name", "restored", "--data-dir", dataDir, "--wal-dir", walDir,
      "--listen-client-urls", endpoint, "--advertise-client-urls", endpoint, "--listen-peer-urls", peer,
      "--initial-advertise-peer-urls", peer, "--initial-cluster", "restored=" + peer,
      "--initial-cluster-token", token, "--log-level", "error"],
    { stdio: ["ignore", "ignore", "pipe"], env: Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith("ETCD_"))) });
    child.stderr.on("data", (chunk) => { log = (log + chunk).slice(-16000); });
    client = new EtcdClient({ endpoints: [endpoint], timeoutMs: 700, connectTimeoutMs: 200 });
    await retry(async () => {
      if (child.exitCode !== null) throw new Error(log || "Upstream server exited");
      await client.get("/restore/key");
    });
    const result = await client.range({ key: Buffer.from("/restore/key") });
    assert.equal(result.kvs[0].value.toString(), "value");
    assert.equal(BigInt(result.header.revision), BigInt(original.header.revision) + 101n);
    assert.equal((await client.leaseTimeToLive("123", true)).keys[0].toString(), "/restore/leased");
    await assert.rejects(client.range({ key: Buffer.from("/restore/key"), revision: original.header.revision }), { status: 11 });
    await client.put("/restore/next", "next");
  } catch (error) { throw new Error("Restored directory handoff failed: " + log, { cause: error }); }
  finally {
    client?.close();
    if (child && child.exitCode === null && child.signalCode === null) {
      const exited = once(child, "exit");
      child.kill("SIGTERM");
      const timer = setTimeout(() => child.kill("SIGKILL"), 5000); timer.unref();
      await exited; clearTimeout(timer);
    }
    await source.close(); await rm(directory, { recursive: true, force: true });
  }
});

test("an upstream restored directory opens with TypeScript", { skip: !process.env.ETCDUTL_REFERENCE_BINARY, timeout: 45000 }, async () => {
  const source = await native(), directory = await mkdtemp(join(tmpdir(), "etcd-restore-handoff-"));
  let server, client;
  try {
    const original = await source.client.put("/restore/key", "value");
    const chunks = [];
    for await (const chunk of source.client.maintenance.snapshot()) chunks.push(chunk.blob);
    const snapshot = join(directory, "snapshot");
    await writeFile(snapshot, Buffer.concat(chunks), { mode: 0o600 });
    const [clientPort, peerPort] = await ports(2), endpoint = url(clientPort), peer = url(peerPort);
    const dataDir = join(directory, "data"), walDir = join(directory, "wal"), token = randomBytes(12).toString("hex");
    await promisify(execFile)(process.env.ETCDUTL_REFERENCE_BINARY, ["snapshot", "restore", snapshot,
      "--name", "restored", "--data-dir", dataDir, "--wal-dir", walDir, "--initial-cluster", "restored=" + peer,
      "--initial-advertise-peer-urls", peer, "--initial-cluster-token", token,
      "--initial-memory-map-size", "67108864", "--bump-revision", "100", "--mark-compacted"]);
    server = createEtcdServer({ name: "restored", dataDir, walDir, listenPeerUrl: peer, listenClientUrls: [endpoint],
      initialCluster: { restored: peer }, clusterToken: token });
    await server.start(); await server.waitForReady();
    client = new EtcdClient({ endpoints: [endpoint] });
    const result = await client.range({ key: Buffer.from("/restore/key") });
    assert.equal(result.kvs[0].value.toString(), "value");
    assert.equal(BigInt(result.header.revision), BigInt(original.header.revision) + 100n);
    await assert.rejects(client.range({ key: Buffer.from("/restore/key"), revision: original.header.revision }), { status: 11 });
    await client.put("/restore/next", "next");
  } finally {
    client?.close(); await server?.close(); await source.close(); await rm(directory, { recursive: true, force: true });
  }
});
