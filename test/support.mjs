import { execFile, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import { EtcdClient } from "../dist/index.js";
import { createEtcdServer } from "../dist/server/index.js";
import { crc32c } from "../dist/core/hash.js";
import { BoltReader } from "../dist/storage/bolt.js";

// Test files run at the same time, and a port is free for a moment before its server listens. Each process therefore takes
// ports from its own part of the range below the one that the system uses for connections.
const PART = 250, PARTS = 80, firstPort = 12000 + process.pid % PARTS * PART;
let nextPort = 0;

export async function ports(count) {
  const listeners = [];
  try {
    for (let tries = 0; listeners.length < count; tries++) {
      const server = createServer(), port = firstPort + nextPort++ % PART;
      try {
        await new Promise((resolve, reject) => server.once("error", reject).listen(port, "127.0.0.1", resolve));
        listeners.push(server);
      } catch (error) {
        if (error.code !== "EADDRINUSE" || tries >= PART) throw error;
      }
    }
    return listeners.map((server) => server.address().port);
  } finally {
    await Promise.all(listeners.map((server) => new Promise((resolve) => server.close(resolve))));
  }
}

export const url = (port) => "http://127.0.0.1:" + port;

export async function retry(action, timeout = 15000) {
  const deadline = Date.now() + timeout;
  let last;
  do {
    try { return await action(); }
    catch (error) { last = error; }
    await delay(50);
  } while (Date.now() < deadline);
  throw last;
}

export async function native(options = {}) {
  const { gateway: useGateway = false, ...serverOptions } = options;
  const directory = await mkdtemp(join(tmpdir(), "etcd-ts-test-"));
  const [clientPort, peerPort, gatewayPort] = await ports(3);
  const endpoint = url(clientPort), peer = url(peerPort);
  let server, client;
  try {
    server = createEtcdServer({
      dataDir: join(directory, "data"), listenClientUrls: [endpoint], listenPeerUrl: peer,
      ...(useGateway ? { listenGatewayUrl: url(gatewayPort) } : {}), ...serverOptions,
    });
    await server.start();
    await server.waitForReady();
    client = new EtcdClient({ endpoints: [endpoint] });
    return { server, client, endpoint, peer, gateway: url(gatewayPort), directory,
      async close() {
        client.close();
        await server.close();
        await rm(directory, { recursive: true, force: true });
      } };
  } catch (error) {
    client?.close();
    await server?.close();
    await rm(directory, { recursive: true, force: true });
    throw error;
  }
}

export async function reference(options = {}) {
  const binary = process.env.ETCD_REFERENCE_BINARY;
  if (!binary) throw new Error("Set ETCD_REFERENCE_BINARY to the etcd v3.7.0 server binary");
  const directory = await mkdtemp(join(tmpdir(), "etcd-reference-test-"));
  const [clientPort, peerPort] = await ports(2);
  const endpoint = url(clientPort), peer = url(peerPort);
  const token = randomBytes(12).toString("hex");
  if (options.snapshot) {
    try {
      if (!process.env.ETCDUTL_REFERENCE_BINARY) throw new Error("Set ETCDUTL_REFERENCE_BINARY to etcdutl v3.7.0");
      await promisify(execFile)(process.env.ETCDUTL_REFERENCE_BINARY, ["snapshot", "restore", options.snapshot,
        "--data-dir", join(directory, "data"), "--name", "reference", "--initial-cluster", "reference=" + peer,
        "--initial-advertise-peer-urls", peer, "--initial-cluster-token", token, "--initial-memory-map-size", "67108864"]);
    } catch (error) {
      await rm(directory, { recursive: true, force: true });
      throw error;
    }
  }
  const processHandle = spawn(binary, [
    "--name", "reference", "--data-dir", join(directory, "data"),
    "--listen-client-urls", endpoint, "--advertise-client-urls", endpoint,
    "--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer,
    "--initial-cluster", "reference=" + peer, "--initial-cluster-token", token,
    "--log-level", "error",
    ...(options.quotaBackendBytes === undefined ? [] : ["--quota-backend-bytes", String(options.quotaBackendBytes)]),
    ...(options.maxRequestBytes === undefined ? [] : ["--max-request-bytes", String(options.maxRequestBytes)]),
    ...(options.heartbeatMs === undefined ? [] : ["--heartbeat-interval", String(options.heartbeatMs)]),
    ...(options.electionMinMs === undefined ? [] : ["--election-timeout", String(options.electionMinMs)]),
    ...(options.bcryptCost === undefined ? [] : ["--bcrypt-cost", String(options.bcryptCost)]),
    ...(options.autoCompactionMode === undefined ? [] : ["--auto-compaction-mode", options.autoCompactionMode]),
    ...(options.autoCompactionRetention === undefined ? [] : ["--auto-compaction-retention", options.autoCompactionRetention]),
    ...(options.cors === undefined ? [] : ["--cors", options.cors.join(",")]),
    ...(options.hostWhitelist === undefined ? [] : ["--host-whitelist", options.hostWhitelist.join(",")]),
    ...(options.grpcMaxConcurrentStreams === undefined ? [] : ["--max-concurrent-streams", String(options.grpcMaxConcurrentStreams)]),
  ], { stdio: ["ignore", "ignore", "pipe"], env: Object.fromEntries(Object.entries(process.env)
    .filter(([key]) => !["ETCD_REFERENCE_BINARY", "ETCDUTL_REFERENCE_BINARY"].includes(key))) });
  let log = "", spawnError;
  processHandle.stderr.on("data", (chunk) => { log = (log + chunk).slice(-16384); });
  processHandle.on("error", (error) => { spawnError = error; });
  const client = new EtcdClient({ endpoints: [endpoint], timeoutMs: 15000, connectTimeoutMs: 250,
    ...(options.username ? { username: options.username, password: options.password } : {}) });
  async function close() {
    client.close();
    if (processHandle.exitCode === null && processHandle.signalCode === null && !spawnError) {
      const exited = new Promise((resolve) => processHandle.once("exit", resolve));
      processHandle.kill("SIGTERM");
      const timer = setTimeout(() => processHandle.kill("SIGKILL"), 5000);
      timer.unref();
      await exited;
      clearTimeout(timer);
    }
    await rm(directory, { recursive: true, force: true });
  }
  try {
    const deadline = Date.now() + 45000;
    while (true) {
      if (spawnError || processHandle.exitCode !== null) throw spawnError ?? new Error(log || "Reference server exited");
      try { await client.get("/__ready", { timeoutMs: 1500 }); break; }
      catch (error) {
        if (Date.now() >= deadline) throw error;
        await delay(50);
      }
    }
    return { client, endpoint, peer, token, directory, close };
  } catch (error) {
    await close();
    throw new Error("Reference startup failed: " + log, { cause: error });
  }
}

export async function pair(action, options = {}, referenceOptions = {}) {
  const local = await native(options);
  let official;
  try {
    official = await reference(referenceOptions);
    return await action(local.client, official.client, local, official);
  } finally {
    await official?.close();
    await local.close();
  }
}

export function normalize(value) {
  if (value instanceof Uint8Array) return { bytes: Buffer.from(value).toString("hex") };
  if (Array.isArray(value)) return value.map(normalize);
  if (value && typeof value === "object") {
    return Object.fromEntries(Object.entries(value)
      .filter(([key]) => !["cluster_id", "member_id", "raft_term"].includes(key))
      .map(([key, item]) => [key, normalize(item)]));
  }
  return value;
}

export async function outcome(action) {
  try { return { value: normalize(await action()) }; }
  catch (error) { return { code: error.status ?? error.code ?? "unexpected", message: error.message }; }
}

/** etcd's `Hash` of a snapshot, computed from the whole file. */
export function hashBackend(data) {
  const backend = new BoltReader(data);
  let hash = 0;
  for (const name of backend.bucketNames()) {
    hash = crc32c(Buffer.from(name), hash);
    for (const { key, value } of backend.bucket(name)) {
      if (name === "meta" && ["consistent_index", "term", "storageVersion"].includes(key.toString())) continue;
      hash = crc32c(value, crc32c(key, hash));
    }
  }
  return hash;
}
