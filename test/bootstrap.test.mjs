import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { createSocket } from "node:dgram";
import * as dns from "node:dns/promises";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { EtcdClient } from "../dist/index.js";
import { createEtcdServer, resolveBootstrap } from "../dist/server/index.js";
import { resolveDnsCluster } from "../dist/server/bootstrap.js";
import { selfSignedTls } from "../dist/server/self-cert.js";
import { native, ports, retry, url } from "./support.mjs";

test("DNS bootstrap resolves secure and plain SRV records", async () => {
  const queries = [];
  const dns = {
    async srv(name) {
      queries.push(name);
      if (name.startsWith("_etcd-server-ssl")) return [{ name: "one.example.", port: 2380 }];
      return [{ name: "two.example.", port: 2381 }, { name: "missing.example.", port: 2382 }];
    },
    async addresses(name) {
      const addresses = { local: ["127.0.0.1"], "one.example": ["127.0.0.1"], "two.example": ["127.0.0.2"] };
      if (!addresses[name]) throw new Error("Unknown address");
      return addresses[name];
    },
  };
  const cluster = await resolveDnsCluster("example", "blue", "one", ["https://local:2380"], dns);
  assert.deepEqual({ ...cluster }, { one: ["https://one.example:2380"], 0: ["http://two.example:2381"] });
  assert.deepEqual(queries, ["_etcd-server-ssl-blue._tcp.example", "_etcd-server-blue._tcp.example"]);
  await assert.rejects(resolveDnsCluster("example", "", "one", ["http://local:2380"], dns), /local member/);
});

test("DNS bootstrap resolves SRV records through the system resolver", { timeout: 10000 }, async () => {
  const socket = createSocket("udp4"), resolver = new dns.Resolver(), queries = [];
  const [port] = await ports(1);
  socket.on("message", (message, remote) => {
    let offset = 12;
    const labels = [];
    while (message[offset]) {
      const length = message[offset++];
      labels.push(message.subarray(offset, offset + length).toString());
      offset += length;
    }
    const name = labels.join("."), question = message.subarray(12, offset + 5);
    queries.push(name);
    const answer = name === "_etcd-server._tcp.cluster.example";
    const header = Buffer.alloc(12);
    message.copy(header, 0, 0, 2);
    header.writeUInt16BE(answer ? 0x8180 : 0x8183, 2);
    header.writeUInt16BE(1, 4);
    header.writeUInt16BE(answer ? 1 : 0, 6);
    const target = Buffer.from([9, ...Buffer.from("localhost"), 0]);
    const data = Buffer.alloc(6); data.writeUInt16BE(port, 4);
    const record = Buffer.alloc(12);
    record.writeUInt16BE(0xc00c, 0); record.writeUInt16BE(33, 2); record.writeUInt16BE(1, 4);
    record.writeUInt32BE(60, 6); record.writeUInt16BE(data.length + target.length, 10);
    socket.send(Buffer.concat(answer ? [header, question, record, data, target] : [header, question]), remote.port, remote.address);
  });
  socket.bind(0, "127.0.0.1"); await once(socket, "listening");
  try {
    resolver.setServers(["127.0.0.1:" + socket.address().port]);
    const result = await resolveDnsCluster("cluster.example", "", "local", ["http://localhost:" + port], {
      srv: (name) => resolver.resolveSrv(name),
      addresses: async (name) => (await dns.lookup(name, { all: true })).map((entry) => entry.address),
    });
    assert.deepEqual(result.local, ["http://localhost:" + port]);
    assert.deepEqual(queries.sort(), ["_etcd-server-ssl._tcp.cluster.example", "_etcd-server._tcp.cluster.example"].sort());
  } finally { socket.close(); }
});

test("registry discovery bootstraps members and restarts without the registry", { timeout: 60000 }, async () => {
  const registry = await native(), directory = await mkdtemp(join(tmpdir(), "etcd-bootstrap-"));
  const allocated = await ports(4), token = randomBytes(12).toString("hex");
  const options = ["a", "b"].map((name, i) => ({ name, dataDir: join(directory, name),
    listenClientUrls: [url(allocated[2 * i])], listenPeerUrl: url(allocated[2 * i + 1]) }));
  const discovery = { endpoints: [registry.endpoint], token, signal: AbortSignal.timeout(45000) };
  let servers = [], clients = [], registryClosed = false;
  try {
    await registry.client.put("/_etcd/registry/" + token + "/_config/size", "2");
    const configured = await Promise.all(options.map((option) => resolveBootstrap(option, discovery)));
    servers = configured.map(createEtcdServer);
    await Promise.all(servers.map((server) => server.start()));
    await Promise.all(servers.map((server) => server.waitForReady()));
    clients = options.map((option) => new EtcdClient({ endpoints: option.listenClientUrls }));
    await clients[0].put("/bootstrap/key", "value");
    assert.equal((await clients[1].get("/bootstrap/key")).toString(), "value");
    await Promise.all(servers.map((server) => server.close())); servers = [];
    await registry.close(); registryClosed = true;
    const restarted = await Promise.all(options.map((option) => resolveBootstrap(option, discovery)));
    servers = restarted.map(createEtcdServer);
    await Promise.all(servers.map((server) => server.start()));
    await Promise.all(servers.map((server) => server.waitForReady()));
    assert.equal((await clients[1].get("/bootstrap/key")).toString(), "value");
  } finally {
    for (const client of clients) client.close();
    await Promise.all(servers.map((server) => server.close()));
    if (!registryClosed) await registry.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("discovery validates configuration and TLS verification", { timeout: 30000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-bootstrap-tls-"));
  const [clientPort, peerPort, memberPort] = await ports(3);
  const endpoint = "https://127.0.0.1:" + clientPort, cert = selfSignedTls(directory, "client", [endpoint]);
  const server = createEtcdServer({ dataDir: join(directory, "registry"), listenClientUrls: [endpoint],
    listenPeerUrl: url(peerPort), clientTls: cert });
  const options = { name: "member", dataDir: join(directory, "member"), listenPeerUrl: url(memberPort) };
  const client = new EtcdClient({ endpoints: [endpoint], tls: { rootCertificates: cert.cert } });
  try {
    await assert.rejects(resolveBootstrap(options, { token: "only" }), /endpoints and token/);
    await assert.rejects(resolveBootstrap({ ...options, initialCluster: { member: url(memberPort) } },
      { srv: "example" }), /bootstrap method/);
    await server.start(); await server.waitForReady();
    await client.put("/_etcd/registry/tls/_config/size", "1");
    await assert.rejects(resolveBootstrap(options, { endpoints: [endpoint], token: "tls",
      requestTimeoutMs: 400, dialTimeoutMs: 200, signal: AbortSignal.timeout(800) }));
    const configured = await resolveBootstrap(options, { endpoints: [endpoint], token: "tls",
      tls: { rootCertificates: cert.cert } });
    assert.equal(configured.initialCluster.member[0], url(memberPort));
    const skipped = await resolveBootstrap(options, { endpoints: [endpoint], token: "tls", insecureSkipTlsVerify: true });
    assert.equal(skipped.clusterToken, "tls");
  } finally { client.close(); await server.close(); await rm(directory, { recursive: true, force: true }); }
});

test("upstream and TypeScript bootstrap through the same registry", {
  skip: !process.env.ETCD_REFERENCE_BINARY, timeout: 90000,
}, async () => {
  const registry = await native(), directory = await mkdtemp(join(tmpdir(), "etcd-discovery-handoff-"));
  const allocated = await ports(4), token = randomBytes(12).toString("hex"), children = [], clients = [];
  const cli = fileURLToPath(new URL("../bin/etcd-ts.js", import.meta.url));
  let registryClosed = false, log = "";
  const start = (i, upstream) => {
    const name = i ? "go" : "ts", endpoint = url(allocated[2 * i]), peer = url(allocated[2 * i + 1]);
    const args = ["--name", name, "--data-dir", join(directory, name), "--listen-client-urls", endpoint,
      "--advertise-client-urls", endpoint, "--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer,
      "--discovery-endpoints", registry.endpoint, "--discovery-token", token];
    const child = spawn(upstream ? process.env.ETCD_REFERENCE_BINARY : process.execPath, upstream
      ? [...args, "--log-level", "error"] : [cli, ...args], { stdio: ["ignore", "ignore", "pipe"],
      env: Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith("ETCD_"))) });
    child.stderr.on("data", (chunk) => { log = (log + chunk).slice(-12000); });
    child.on("error", (error) => { log += error.message; });
    children.push(child);
    return child;
  };
  const stop = async (child) => {
    if (child.exitCode !== null || child.signalCode !== null) return;
    const exited = once(child, "exit"); child.kill("SIGTERM");
    const timer = setTimeout(() => child.kill("SIGKILL"), 5000); timer.unref();
    await exited; clearTimeout(timer);
  };
  try {
    await registry.client.put("/_etcd/registry/" + token + "/_config/size", "2");
    const ts = start(0, false), go = start(1, true);
    for (const i of [0, 1]) clients.push(new EtcdClient({ endpoints: [url(allocated[2 * i])],
      timeoutMs: 1000, connectTimeoutMs: 200 }));
    await retry(async () => {
      if (ts.exitCode !== null || go.exitCode !== null) throw new Error(log);
      await clients[0].put("/mixed", "value");
      assert.equal((await clients[1].get("/mixed")).toString(), "value");
    }, 45000);
    await stop(ts);
    await registry.close(); registryClosed = true;
    const restarted = start(0, false);
    await retry(async () => {
      if (restarted.exitCode !== null) throw new Error(log);
      assert.equal((await clients[0].get("/mixed")).toString(), "value");
    }, 30000);
  } catch (error) { throw new Error("Discovery handoff failed: " + log, { cause: error }); }
  finally {
    for (const client of clients) client.close();
    await Promise.all(children.map(stop));
    if (!registryClosed) await registry.close();
    await rm(directory, { recursive: true, force: true });
  }
});
