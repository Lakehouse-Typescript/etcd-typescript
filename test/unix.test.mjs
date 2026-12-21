import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { request } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { EtcdClient } from "../dist/index.js";
import { createEtcdServer } from "../dist/server/index.js";
import { ports, retry, url } from "./support.mjs";

const execute = promisify(execFile);

async function socketServer(upstream, action) {
  const directory = await mkdtemp(join(tmpdir(), "etcd-unix-"));
  const socket = join(directory, "client.sock"), endpoint = "unix://" + socket;
  const peer = url((await ports(1))[0]);
  const client = new EtcdClient({ endpoints: [endpoint], timeoutMs: 1500, connectTimeoutMs: 300 });
  let server, child, log = "";
  try {
    if (upstream) {
      child = spawn(process.env.ETCD_REFERENCE_BINARY, ["--name", "socket", "--data-dir", join(directory, "data"),
        "--listen-client-urls", endpoint, "--advertise-client-urls", endpoint, "--listen-peer-urls", peer,
        "--initial-advertise-peer-urls", peer, "--initial-cluster", "socket=" + peer, "--log-level", "error"],
      { stdio: ["ignore", "ignore", "pipe"], env: Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith("ETCD_"))) });
      child.stderr.on("data", (chunk) => { log = (log + chunk).slice(-16000); });
      child.on("error", (error) => { log += error.message; });
    } else {
      server = createEtcdServer({ name: "socket", dataDir: join(directory, "data"),
        listenClientUrls: [endpoint], listenPeerUrl: peer });
      await server.start();
    }
    await retry(async () => {
      if (child && child.exitCode !== null) throw new Error(log || "Upstream server exited");
      await client.put("/socket", "ready");
    }, 20000);
    await action({ client, endpoint, socket });
  } catch (error) { throw new Error("Unix socket exchange failed: " + log, { cause: error }); }
  finally {
    client.close(); await server?.close();
    if (child && child.exitCode === null && child.signalCode === null) {
      const exited = new Promise((resolve) => child.once("exit", resolve));
      child.kill("SIGTERM");
      const timer = setTimeout(() => child.kill("SIGKILL"), 5000); timer.unref();
      await exited; clearTimeout(timer);
    }
    await rm(directory, { recursive: true, force: true });
  }
}

test("Unix client listeners serve gRPC and HTTP", { timeout: 30000 }, () => socketServer(false, async ({ client, endpoint, socket }) => {
  assert.equal((await client.get("/socket")).toString(), "ready");
  assert.deepEqual((await client.cluster.list()).members[0].clientURLs, [endpoint]);
  const version = await new Promise((resolve, reject) => {
    const call = request({ socketPath: socket, path: "/version" }, (response) => {
      let data = "";
      response.setEncoding("utf8");
      response.on("data", (chunk) => { data += chunk; });
      response.on("end", () => resolve(JSON.parse(data)));
    });
    call.on("error", reject); call.end();
  });
  assert.equal(version.etcdserver, "3.7.0");
  const alternate = new EtcdClient({ endpoints: ["unix:" + socket] });
  try { assert.equal((await alternate.get("/socket")).toString(), "ready"); } finally { alternate.close(); }
}));

test("separate HTTP listeners accept Unix socket URLs", { timeout: 30000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-split-unix-"));
  const grpcSocket = join(directory, "grpc.sock"), httpSocket = join(directory, "http.sock");
  const peer = url((await ports(1))[0]);
  let server, client;
  try {
    server = createEtcdServer({ dataDir: join(directory, "data"), listenClientUrls: ["unix://" + grpcSocket],
      listenClientHttpUrls: ["unix://" + httpSocket], listenPeerUrl: peer });
    await server.start(); await server.waitForReady();
    client = new EtcdClient({ endpoints: ["unix://" + grpcSocket] });
    await client.put("/split-unix", "ready");
    const version = await new Promise((resolve, reject) => {
      const call = request({ socketPath: httpSocket, path: "/version" }, (response) => {
        let body = ""; response.setEncoding("utf8");
        response.on("data", (chunk) => { body += chunk; });
        response.on("end", () => resolve(JSON.parse(body)));
      });
      call.on("error", reject); call.end();
    });
    assert.equal(version.etcdserver, "3.7.0");
    await assert.rejects(new Promise((resolve, reject) => {
      const call = request({ socketPath: grpcSocket, path: "/version" }, resolve);
      call.on("error", reject); call.end();
    }));
  } finally { client?.close(); await server?.close(); await rm(directory, { recursive: true, force: true }); }
});

test("a Unix client connects to upstream", { skip: !process.env.ETCD_REFERENCE_BINARY, timeout: 30000 }, () =>
  socketServer(true, async ({ client }) => {
    await client.put("/socket", "upstream");
    assert.equal((await client.get("/socket")).toString(), "upstream");
  }));

test("upstream etcdctl connects to a Unix listener", { skip: !process.env.ETCDCTL_REFERENCE_BINARY, timeout: 30000 }, () =>
  socketServer(false, async ({ client, endpoint }) => {
    await execute(process.env.ETCDCTL_REFERENCE_BINARY, ["--endpoints=" + endpoint, "--command-timeout=10s", "put", "/socket", "etcdctl"],
      { env: { ...process.env, ETCDCTL_API: "3" }, timeout: 15000 });
    assert.equal((await client.get("/socket")).toString(), "etcdctl");
  }));

for (const peerProtocol of ["etcd", "native"]) {
  test("Unix peers replicate with the " + peerProtocol + " transport", { timeout: 45000 }, async () => {
    const directory = await mkdtemp(join(tmpdir(), "etcd-unix-peers-"));
    const allocated = (await ports(3)).map(url);
    const peers = ["unix://" + join(directory, "peer.sock"), allocated[0]];
    const endpoints = allocated.slice(1);
    const initialCluster = { a: peers[0], b: peers[1] }, peerSecret = randomBytes(32);
    const servers = peers.map((peer, i) => createEtcdServer({
      name: i ? "b" : "a", dataDir: join(directory, "data" + i), listenPeerUrl: peer,
      listenClientUrls: [endpoints[i]], initialCluster, peerProtocol, peerSecret, strictReconfigCheck: false,
    }));
    const clients = endpoints.map((endpoint) => new EtcdClient({ endpoints: [endpoint], timeoutMs: 4000, connectTimeoutMs: 400 }));
    try {
      await Promise.all(servers.map((server) => server.start()));
      await Promise.all(servers.map((server) => retry(() => server.waitForReady(), 20000)));
      await clients[0].put("/unix-peer/a", "one");
      await clients[1].put("/unix-peer/b", "two");
      for (const client of clients) {
        assert.equal((await client.get("/unix-peer/a")).toString(), "one");
        assert.equal((await client.get("/unix-peer/b")).toString(), "two");
      }
      const learner = await clients[0].cluster.add(["unix://" + join(directory, "learner.sock")], true);
      assert.equal(learner.member.peerURLs[0], "unix://" + join(directory, "learner.sock"));
      await clients[1].cluster.remove(learner.member.ID);
    } finally {
      clients.forEach((client) => client.close());
      await Promise.allSettled(servers.map((server) => server.close()));
      await rm(directory, { recursive: true, force: true });
    }
  });
}

test("encrypted Unix peers replicate", { timeout: 45000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-unix-tls-"));
  const endpoints = (await ports(2)).map(url);
  const peers = [0, 1].map((i) => "unixs://" + join(directory, "peer" + i + ".sock"));
  const initialCluster = { a: peers[0], b: peers[1] };
  const servers = peers.map((peer, i) => createEtcdServer({
    name: i ? "b" : "a", dataDir: join(directory, "data" + i), listenPeerUrl: peer,
    listenClientUrls: [endpoints[i]], initialCluster, peerAutoTls: true,
  }));
  const clients = endpoints.map((endpoint) => new EtcdClient({ endpoints: [endpoint], timeoutMs: 4000, connectTimeoutMs: 400 }));
  try {
    await Promise.all(servers.map((server) => server.start()));
    await Promise.all(servers.map((server) => retry(() => server.waitForReady(), 20000)));
    await clients[0].put("/encrypted-peer", "ready");
    assert.equal((await clients[1].get("/encrypted-peer")).toString(), "ready");
  } finally {
    clients.forEach((client) => client.close());
    await Promise.allSettled(servers.map((server) => server.close()));
    await rm(directory, { recursive: true, force: true });
  }
});

test("Unix peer URLs interoperate with an upstream member", {
  skip: !process.env.ETCD_REFERENCE_BINARY, timeout: 60000,
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-unix-mixed-"));
  const [goEndpoint, tsEndpoint] = (await ports(2)).map(url);
  const token = randomBytes(12).toString("hex");
  const socketNames = ["go-" + token + ":1", "ts-" + token + ":1"];
  const peers = socketNames.map((name) => "unix://" + name);
  const initialCluster = { go: peers[0], ts: peers[1] };
  const cluster = "go=" + peers[0] + ",ts=" + peers[1];
  const child = spawn(process.env.ETCD_REFERENCE_BINARY, [
    "--name", "go", "--data-dir", join(directory, "go"), "--listen-client-urls", goEndpoint,
    "--advertise-client-urls", goEndpoint, "--listen-peer-urls", peers[0],
    "--initial-advertise-peer-urls", peers[0], "--initial-cluster", cluster,
    "--initial-cluster-token", token, "--log-level", "error",
  ], { stdio: ["ignore", "ignore", "pipe"], env: Object.fromEntries(
    Object.entries(process.env).filter(([key]) => !key.startsWith("ETCD_"))) });
  let log = "";
  child.stderr.on("data", (chunk) => { log = (log + chunk).slice(-12000); });
  child.on("error", (error) => { log += error.message; });
  const server = createEtcdServer({ name: "ts", dataDir: join(directory, "ts"), listenPeerUrl: peers[1],
    listenClientUrls: [tsEndpoint], initialCluster, clusterToken: token });
  const clients = [goEndpoint, tsEndpoint].map((endpoint) => new EtcdClient({ endpoints: [endpoint], timeoutMs: 4000, connectTimeoutMs: 400 }));
  try {
    await server.start();
    await retry(async () => {
      if (child.exitCode !== null) throw new Error(log || "Upstream server exited");
      await Promise.all(clients.map((client) => client.get("/ready")));
    }, 25000);
    await clients[0].put("/unix-mixed/go", "upstream");
    await clients[1].put("/unix-mixed/ts", "typescript");
    assert.equal((await clients[1].get("/unix-mixed/go")).toString(), "upstream");
    assert.equal((await clients[0].get("/unix-mixed/ts")).toString(), "typescript");
    const statuses = await Promise.all(clients.map((client) => client.maintenance.status()));
    const leader = statuses.findIndex((status) => status.header.member_id === status.leader);
    const target = statuses[1 - leader].header.member_id;
    await clients[leader].maintenance.moveLeader(target);
    await retry(async () => assert.equal((await clients[1].maintenance.status()).leader, target), 15000);
  } catch (error) { throw new Error("Unix peer exchange failed: " + log, { cause: error }); }
  finally {
    clients.forEach((client) => client.close());
    await server.close();
    if (child.exitCode === null && child.signalCode === null) {
      const exited = new Promise((resolve) => child.once("exit", resolve));
      child.kill("SIGTERM");
      const timer = setTimeout(() => child.kill("SIGKILL"), 5000); timer.unref();
      await exited; clearTimeout(timer);
    }
    await Promise.all(socketNames.map((name) => rm(join(process.cwd(), name), { force: true })));
    await rm(directory, { recursive: true, force: true });
  }
});
