import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { EtcdClient } from "../dist/index.js";
import { createEtcdServer, createJoiningEtcdServer } from "../dist/server/index.js";
import { ports, retry, url } from "./support.mjs";

async function scenario(goFirst, action, delayedVoter = false) {
  const binary = process.env.ETCD_REFERENCE_BINARY;
  if (!binary) throw new Error("Set ETCD_REFERENCE_BINARY to etcd v3.7.0");
  const directory = await mkdtemp(join(tmpdir(), "etcd-membership-test-"));
  const allocated = await ports(4), endpoints = allocated.slice(0, 2).map(url), peers = allocated.slice(2).map(url);
  const token = randomBytes(12).toString("hex"), initialCluster = { a: peers[0], b: peers[1] };
  const clients = endpoints.map((endpoint) => new EtcdClient({ endpoints: [endpoint], timeoutMs: 2000, connectTimeoutMs: 300 }));
  let child, server, log = "";
  const startGo = (i, joining) => {
    const names = joining ? "a=" + peers[0] + ",b=" + peers[1] : (i === 0 ? "a=" + peers[0] : "b=" + peers[1]);
    child = spawn(binary, ["--name", i ? "b" : "a", "--data-dir", join(directory, "go"),
      "--listen-client-urls", endpoints[i], "--advertise-client-urls", endpoints[i], "--listen-peer-urls", peers[i],
      "--initial-advertise-peer-urls", peers[i], "--initial-cluster", names, "--initial-cluster-token", token,
      "--initial-cluster-state", joining ? "existing" : "new", "--log-level", "error"],
    { stdio: ["ignore", "ignore", "pipe"], env: Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith("ETCD_"))) });
    child.stderr.on("data", (chunk) => { log = (log + chunk).slice(-16000); });
  };
  const startTs = async (i, joining) => {
    const options = { name: i ? "b" : "a", dataDir: join(directory, "ts"), listenClientUrls: [endpoints[i]],
      listenPeerUrl: peers[i], clusterToken: token, initialCluster: joining ? initialCluster : { [i ? "b" : "a"]: peers[i] } };
    server = joining ? await createJoiningEtcdServer(options) : createEtcdServer(options);
    await server.start();
  };
  try {
    if (goFirst) startGo(0, false); else await startTs(0, false);
    await retry(() => clients[0].put("/before", "value"));
    const { member } = await clients[0].cluster.add([peers[1]], !delayedVoter);
    if (delayedVoter) {
      await retry(async () => assert.equal((await clients[0].maintenance.status()).leader, "0"), 10000);
    }
    if (goFirst) await startTs(1, true); else startGo(1, true);
    await retry(() => clients[1].maintenance.status(), 20000);
    if (!delayedVoter) {
      await retry(async () => {
        const result = await clients[1].range({ key: Buffer.from("/before"), serializable: true });
        assert.equal(result.kvs[0]?.value.toString(), "value");
      }, 20000);
      assert.match(await (await fetch(endpoints[1] + "/metrics")).text(), /etcd_server_is_learner 1\n/);
      for (const request of [() => clients[1].put("/forbidden", "value"), () => clients[1].get("/before"),
        () => clients[1].cluster.list(), () => clients[1].rpc("KV", "Txn", {})]) {
        await assert.rejects(request(), { status: 9, message: "etcdserver: rpc not supported for learner" });
      }
      await retry(async () => {
        const result = await clients[0].cluster.promote(member.ID);
        assert.equal(result.members.find((m) => m.ID === member.ID)?.isLearner ?? false, false);
      }, 20000);
      await retry(async () => {
        assert.match(await (await fetch(endpoints[1] + "/metrics")).text(), /etcd_server_is_learner 0\n/);
      });
    }
    await retry(() => clients[1].put("/after", "joined"));
    assert.equal((await clients[0].get("/after")).toString(), "joined");
    await action?.({ clients, server, member });
  } catch (error) { throw new Error("Membership handoff failed: " + log, { cause: error }); }
  finally {
    for (const client of clients) client.close();
    await server?.close();
    if (child && child.exitCode === null && child.signalCode === null) {
      const exit = new Promise((resolve) => child.once("exit", resolve));
      child.kill("SIGTERM");
      const timer = setTimeout(() => child.kill("SIGKILL"), 5000); timer.unref();
      await exit; clearTimeout(timer);
    }
    await rm(directory, { recursive: true, force: true });
  }
}

test("a TypeScript learner joins an upstream cluster", { timeout: 60000 }, () => scenario(true));
test("an upstream learner joins a TypeScript cluster", { timeout: 60000 }, () => scenario(false));
test("a delayed TypeScript voter restores an upstream cluster", { timeout: 60000 }, () => scenario(true, undefined, true));
test("a delayed upstream voter restores a TypeScript cluster", { timeout: 60000 }, () => scenario(false, undefined, true));
