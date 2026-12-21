import assert from "node:assert/strict";
import { spawn, execFile } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { EtcdClient } from "../dist/index.js";
import { identityFor } from "../dist/server/config.js";
import { configFileArguments } from "../dist/server/config-file.js";
import { ports, retry, url } from "./support.mjs";

test("initial peer advertisement agrees with the initial cluster", () => {
  const address = "http://localhost:2380";
  assert.deepEqual(identityFor({ name: "one", initialAdvertisePeerUrls: [address] }).genesis.members[0].peerUrls, [address]);
  assert.throws(() => identityFor({ name: "one", initialCluster: { one: address },
    initialAdvertisePeerUrls: ["http://localhost:2381"] }), /must match/);
});

test("server CLI accepts upstream cluster and advertise flags together", { timeout: 45000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-cli-config-"));
  const [clientPort, peerPort] = (await ports(2)).map(url);
  const peerListen = peerPort.replace("http:", "https:");
  const advertised = peerListen.replace("127.0.0.1", "localhost");
  const signingKey = join(directory, "signing.key");
  await writeFile(signingKey, randomBytes(32), { mode: 0o600 });
  const child = spawn(process.execPath, ["bin/etcd-ts.js", "--name", "one", "--data-dir", join(directory, "data"),
    "--listen-client-urls", clientPort, "--listen-peer-urls", peerListen, "--initial-advertise-peer-urls", advertised,
    "--initial-cluster", `one=${advertised}`, "--feature-gates",
    "LeaseCheckpoint=true,LeaseCheckpointPersist=true,InitialCorruptCheck=true,FastLeaseKeepAlive=false",
    "--heartbeat-interval", "100", "--election-timeout", "1000",
    "--backend-batch-interval", "250ms", "--backend-batch-limit", "1",
    "--auto-tls=false", "--peer-auto-tls", "--self-signed-cert-validity", "2",
    "--bcrypt-cost", "4",
    "--auth-token", `jwt,sign-method=HS256,priv-key=${signingKey},ttl=5m`],
  { stdio: ["ignore", "ignore", "pipe"] });
  let log = "";
  child.stderr.on("data", (chunk) => { log += chunk; });
  const client = new EtcdClient({ endpoints: [clientPort], timeoutMs: 3000, connectTimeoutMs: 1000 });
  try {
    await retry(async () => {
      if (child.exitCode !== null) throw new Error(log || "Server exited");
      await client.put("/cli", "ready");
    }, 30000);
    assert.match((await readFile(join(directory, "data", "fixtures", "peer", "cert.pem"))).toString(), /BEGIN CERTIFICATE/);
    assert.deepEqual((await client.cluster.list()).members[0].peerURLs, [advertised]);
    await client.auth.addUser("root", "root-password");
    await client.auth.grantRole("root", "root");
    await client.auth.enable();
    const { token } = await client.auth.authenticate("root", "root-password");
    assert.equal(token.split(".").length, 3);
    const authenticated = new EtcdClient({ endpoints: [clientPort], token });
    try { await authenticated.put("/jwt", "ready"); } finally { authenticated.close(); }
  } catch (error) {
    throw new Error("CLI startup failed: " + log, { cause: error });
  } finally {
    client.close();
    if (child.exitCode === null && child.signalCode === null) {
      const exited = once(child, "exit");
      child.kill("SIGTERM");
      const timer = setTimeout(() => child.kill("SIGKILL"), 5000);
      timer.unref();
      await exited;
      clearTimeout(timer);
    }
    await rm(directory, { recursive: true, force: true });
  }
});

test("checkpoint persistence requires checkpointing", async () => {
  const run = promisify(execFile);
  await assert.rejects(run(process.execPath, ["bin/etcd-ts.js", "--feature-gates", "LeaseCheckpointPersist=true"]),
    { stderr: /LeaseCheckpointPersist requires LeaseCheckpoint/ });
});

test("YAML durations preserve upstream nanosecond values", async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-config-duration-"));
  const config = join(directory, "etcd.yml");
  const types = { "backend-batch-interval": { type: "string" }, "grpc-keepalive-interval": { type: "string" },
    "snapshot-count": { type: "string" }, "corrupt-check-time": { type: "string" } };
  try {
    await writeFile(config, "backend-batch-interval: 100000000\ngrpc-keepalive-interval: 9007199254740993\n" +
      "snapshot-count: 10000\ncorrupt-check-time: 5s\n");
    assert.deepEqual(await configFileArguments(config, types), ["--backend-batch-interval=100000000ns",
      "--grpc-keepalive-interval=9007199254740993ns", "--snapshot-count=10000", "--corrupt-check-time=5s"]);
    await writeFile(config, "backend-batch-interval: 9223372036854775808\n");
    await assert.rejects(configFileArguments(config, types), /Invalid configuration duration/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("YAML configuration supplies server settings and takes precedence", { timeout: 30000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-config-file-"));
  const [clientPort, peerPort, metricsPort] = (await ports(3)).map(url);
  const config = join(directory, "etcd.yml");
  await writeFile(config, `name: configured\ndata-dir: ${JSON.stringify(join(directory, "data"))}\n` +
    `listen-client-urls: ${clientPort}\nlisten-peer-urls: ${peerPort}\nlisten-metrics-urls: ${metricsPort}\n` +
    `strict-reconfig-check: false\nbcrypt-cost: 4\nsnapshot-catchup-entries: 25\nenable-grpc-gateway: false\npre-vote: false\n` +
    `log-level: error\nlog-format: console\ngrpc-keepalive-interval: 5000000000\ngrpc-keepalive-timeout: 2000000000\n` +
    `enable-pprof: true\ndiscovery-fallback: proxy\nproxy: off\nproxy-failure-wait: 5000\nproxy-read-timeout: 0\n` +
    `max-concurrent-streams: 2\ntls-min-version: TLS1.2\ntls-max-version: TLS1.2\n` +
    `cipher-suites: [TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256]\ncors: ["https://app.example:8443"]\n` +
    `host-whitelist: [127.0.0.1]\n` +
    `client-transport-security:\n  auto-tls: false\n`);
  const child = spawn(process.execPath, ["bin/etcd-ts.js", "--config-file", config, "--name", "ignored"], {
    stdio: ["ignore", "ignore", "pipe"], env: { ...process.env, ETCD_CONFIG_FILE: join(directory, "missing.yml"), ETCD_NAME: "ignored" },
  });
  let log = "";
  child.stderr.on("data", (chunk) => { log += chunk; });
  const client = new EtcdClient({ endpoints: [clientPort], timeoutMs: 1500, connectTimeoutMs: 300 });
  try {
    await retry(async () => {
      if (child.exitCode !== null) throw new Error(log || "Server exited");
      await client.put("/config", "ready");
    }, 15000);
    assert.equal((await client.cluster.list()).members[0].name, "configured");
    assert.equal((await client.get("/config")).toString(), "ready");
    assert.equal((await fetch(clientPort + "/v3/kv/put", { method: "POST", body: "{}" })).status, 404);
    assert.equal((await fetch(clientPort + "/health", { headers: { origin: "https://app.example:8443" } }))
      .headers.get("access-control-allow-origin"), "https://app.example:8443");
    assert.equal((await fetch(metricsPort + "/readyz")).status, 200);
    assert.match(await (await fetch(metricsPort + "/metrics")).text(), /etcd_server_has_leader 1/);
    assert.match(await (await fetch(clientPort + "/debug/pprof/heap?debug=1")).text(), /Sampled heap allocations/);
    assert.equal((await fetch(metricsPort + "/debug/pprof/")).status, 404);
    assert.equal((await fetch(metricsPort + "/v3/kv/put", { method: "POST", body: "{}" })).status, 404);
    assert.equal((await fetch(metricsPort + "/version")).status, 404);
  } finally {
    client.close();
    if (child.exitCode === null && child.signalCode === null) {
      const exit = once(child, "exit"); child.kill("SIGTERM");
      const timer = setTimeout(() => child.kill("SIGKILL"), 5000); timer.unref();
      await exit; clearTimeout(timer);
    }
    await rm(directory, { recursive: true, force: true });
  }
});

test("environment settings match server flags and reject conflicting values", { timeout: 30000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-config-env-"));
  const [clientPort, peerPort] = (await ports(2)).map(url);
  const env = { ...process.env, ETCD_NAME: "environment", ETCD_DATA_DIR: join(directory, "data"),
    ETCD_LISTEN_CLIENT_URLS: clientPort, ETCD_LISTEN_PEER_URLS: peerPort, ETCD_STRICT_RECONFIG_CHECK: "false" };
  const child = spawn(process.execPath, ["bin/etcd-ts.js"], { stdio: ["ignore", "ignore", "pipe"], env });
  let log = "";
  child.stderr.on("data", (chunk) => { log += chunk; });
  const client = new EtcdClient({ endpoints: [clientPort], timeoutMs: 1500, connectTimeoutMs: 300 });
  try {
    await retry(async () => {
      if (child.exitCode !== null) throw new Error(log || "Server exited");
      await client.put("/env", "ready");
    }, 15000);
    assert.equal((await client.cluster.list()).members[0].name, "environment");
    const run = promisify(execFile);
    await assert.rejects(run(process.execPath, ["bin/etcd-ts.js", "--name", "flag"], { env }),
      { stderr: /Conflicting environment variable: ETCD_NAME/ });
  } finally {
    client.close();
    if (child.exitCode === null && child.signalCode === null) {
      const exit = once(child, "exit"); child.kill("SIGTERM");
      const timer = setTimeout(() => child.kill("SIGKILL"), 5000); timer.unref();
      await exit; clearTimeout(timer);
    }
    await rm(directory, { recursive: true, force: true });
  }
});

test("startup releases the peer listener when the client port is occupied", { timeout: 15000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-startup-failure-"));
  const occupied = createServer();
  await new Promise((resolve, reject) => occupied.once("error", reject).listen(0, "127.0.0.1", resolve));
  const [peerPort] = await ports(1);
  const child = spawn(process.execPath, ["bin/etcd-ts.js", "--data-dir", directory,
    "--listen-client-urls", url(occupied.address().port), "--listen-peer-urls", `https://127.0.0.1:${peerPort}`,
    "--peer-auto-tls"], { stdio: ["ignore", "ignore", "pipe"] });
  let log = "";
  child.stderr.on("data", (chunk) => { log += chunk; });
  const timer = setTimeout(() => child.kill("SIGKILL"), 10000);
  try {
    const [code] = await once(child, "exit");
    assert.equal(code, 1, log);
    assert.match(log, /EADDRINUSE/);
    const peer = createServer();
    await new Promise((resolve, reject) => peer.once("error", reject).listen(peerPort, "127.0.0.1", resolve));
    await new Promise((resolve) => peer.close(resolve));
  } finally {
    clearTimeout(timer);
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
    await new Promise((resolve) => occupied.close(resolve));
    await rm(directory, { recursive: true, force: true });
  }
});
