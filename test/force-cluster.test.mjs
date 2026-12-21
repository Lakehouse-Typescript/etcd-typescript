import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { EtcdClient } from "../dist/index.js";
import { createEtcdServer } from "../dist/server/index.js";
import { ports, retry, url } from "./support.mjs";

for (const upstream of [false, true]) test("force new cluster from " + (upstream ? "upstream" : "TypeScript") + " storage", {
  skip: upstream && !process.env.ETCD_REFERENCE_BINARY, timeout: 100000,
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-force-cluster-")), allocated = await ports(6);
  const peers = [0, 1, 2].map((i) => url(allocated[2 * i + 1]));
  const endpoints = [0, 1, 2].map((i) => url(allocated[2 * i]));
  const initialCluster = Object.fromEntries(peers.map((peer, i) => ["n" + i, peer]));
  const cluster = Object.entries(initialCluster).map(([name, peer]) => name + "=" + peer).join(",");
  const token = randomBytes(12).toString("hex"), cli = fileURLToPath(new URL("../bin/etcd-ts.js", import.meta.url));
  const options = peers.map((peer, i) => ({ name: "n" + i, dataDir: join(directory, "n" + i),
    listenPeerUrl: peer, listenClientUrls: [endpoints[i]], initialCluster, clusterToken: token }));
  const args = (i) => ["--name", "n" + i, "--data-dir", options[i].dataDir,
    "--listen-client-urls", endpoints[i], "--advertise-client-urls", endpoints[i],
    "--listen-peer-urls", peers[i], "--initial-advertise-peer-urls", peers[i],
    "--initial-cluster", cluster, "--initial-cluster-token", token];
  const children = [], clients = endpoints.map((endpoint) => new EtcdClient({ endpoints: [endpoint], timeoutMs: 8000, connectTimeoutMs: 1000 }));
  let servers = [], log = "";
  const start = (command, arguments_) => {
    const child = spawn(command, arguments_, { stdio: ["ignore", "ignore", "pipe"],
      env: Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith("ETCD_"))) });
    child.stderr.on("data", (chunk) => { log = (log + chunk).slice(-12000); });
    child.on("error", (error) => { log += error.message; });
    children.push(child);
    return child;
  };
  const stop = async (child, signal = "SIGTERM") => {
    if (child.exitCode !== null || child.signalCode !== null) return;
    const exited = once(child, "exit"); child.kill(signal);
    const timer = setTimeout(() => child.kill("SIGKILL"), 5000); timer.unref();
    await exited; clearTimeout(timer);
  };
  const ready = (i, child) => retry(async () => {
    if (child && (child.exitCode !== null || child.signalCode !== null)) throw new Error(log || "Member exited");
    await clients[i].get("/ready");
  }, 45000);
  try {
    if (upstream) {
      const processes = [0, 1, 2].map((i) => start(process.env.ETCD_REFERENCE_BINARY, [...args(i), "--log-level", "error"]));
      await Promise.all(processes.map((child, i) => ready(i, child)));
    } else {
      servers = options.map(createEtcdServer);
      await Promise.all(servers.map((server) => server.start()));
      await Promise.all(servers.map((server) => retry(() => server.waitForReady(), 45000)));
    }
    for (let i = 0; i < 6; i++) await retry(() => clients[0].put("/before/" + i, "value"));
    assert.equal((await clients[0].cluster.list()).members.length, 3);
    assert.equal((await clients[0].get("/before/5"))?.toString(), "value");
    // A snapshot flushes the member's applied state before the simulated crash.
    for await (const _ of clients[0].maintenance.snapshot()) {}
    await Promise.all(servers.map((server) => server.close())); servers = [];
    await Promise.all(children.map((child) => stop(child, "SIGKILL")));
    const forced = start(process.execPath, [cli, "--name", "n0", "--data-dir", options[0].dataDir,
      "--listen-client-urls", endpoints[0], "--advertise-client-urls", endpoints[0],
      "--listen-peer-urls", peers[0], "--initial-advertise-peer-urls", peers[0], "--force-new-cluster"]);
    await ready(0, forced);
    assert.equal((await clients[0].cluster.list()).members.length, 1);
    assert.equal((await clients[0].get("/before/5")).toString(), "value");
    await clients[0].put("/after", "recovered");
    await stop(forced);
    if (process.env.ETCD_REFERENCE_BINARY) {
      const reopened = start(process.env.ETCD_REFERENCE_BINARY, [...args(0), "--log-level", "error"]);
      await ready(0, reopened);
      assert.equal((await clients[0].cluster.list()).members.length, 1);
      assert.equal((await clients[0].get("/after")).toString(), "recovered");
      await stop(reopened);
    }
    const reopened = createEtcdServer(options[0]); servers.push(reopened);
    await reopened.start(); await reopened.waitForReady();
    assert.equal((await clients[0].cluster.list()).members.length, 1);
    assert.equal((await clients[0].get("/after")).toString(), "recovered");
  } catch (error) { throw new Error("Cluster recovery failed: " + log, { cause: error }); }
  finally {
    for (const client of clients) client.close();
    await Promise.all(servers.map((server) => server.close()));
    await Promise.all(children.map((child) => stop(child)));
    await rm(directory, { recursive: true, force: true });
  }
});
