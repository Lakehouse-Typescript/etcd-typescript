import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { closeSync, mkdtempSync, openSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import test from "node:test";
import { EtcdClient } from "../dist/index.js";
import { nativeBindings } from "../dist/core/native.js";
import { native, ports, retry, url } from "./support.mjs";

const binary = fileURLToPath(new URL("../bin/etcd-ts.js", import.meta.url));

/** Members in their own processes, so that one can end without any chance to clean up. */
async function processes(count) {
  const directory = mkdtempSync(join(tmpdir(), "etcd-crash-")), numbers = await ports(count * 2);
  const members = Array.from({ length: count }, (_, i) => ({ name: "m" + i, client: url(numbers[i * 2]), peer: url(numbers[i * 2 + 1]), errors: "" }));
  const cluster = members.map(({ name, peer }) => `${name}=${peer}`).join(",");
  const start = (member) => {
    member.child = spawn(process.execPath, [binary, "--name", member.name, "--data-dir", join(directory, member.name),
      "--listen-client-urls", member.client, "--advertise-client-urls", member.client, "--listen-peer-urls", member.peer,
      "--initial-advertise-peer-urls", member.peer, "--initial-cluster", cluster, "--snapshot-count", "100", "--snapshot-catchup-entries", "20"],
    { stdio: ["ignore", "ignore", "pipe"] });
    member.child.stderr.on("data", (data) => { member.errors = (member.errors + data).slice(-4000); });
  };
  const kill = async ({ child }) => {
    if (child.exitCode !== null || child.signalCode !== null) return;
    const exited = new Promise((resolve) => child.once("exit", resolve));
    child.kill("SIGKILL");
    await exited;
  };
  members.forEach(start);
  const clients = members.map(({ client }) => new EtcdClient({ endpoints: [client], timeoutMs: 1000 }));
  return { members, clients, start, kill, async close() {
    clients.forEach((client) => client.close());
    await Promise.all(members.map(kill));
    rmSync(directory, { recursive: true, force: true });
  } };
}

test("members killed while they write keep every confirmed write", { timeout: 120000 }, async () => {
  const cluster = await processes(3), { members, clients } = cluster;
  try {
    await Promise.all(clients.map((client) => retry(() => client.put("/ready", "yes"), 30000)));
    const confirmed = new Map();
    let running = true, sequence = 0;
    const writers = Array.from({ length: 12 }, async (_, i) => {
      while (running) {
        const key = `/crash/${String(sequence++).padStart(6, "0")}`;
        try {
          const { header } = await clients[i % 3].put(key, key);
          confirmed.set(key, header.revision);
        } catch { await delay(30); }
      }
    });
    for (const victims of [[0], [1], [2], [0, 1, 2], [1, 2]]) {
      await delay(700);
      await Promise.all(victims.map((i) => cluster.kill(members[i])));
      await delay(200);
      victims.forEach((i) => cluster.start(members[i]));
      const { size } = confirmed;
      await retry(async () => assert.ok(confirmed.size > size + 20), 20000);
    }
    running = false;
    await Promise.all(writers);
    assert.ok(confirmed.size > 100);
    assert.equal(new Set(confirmed.values()).size, confirmed.size, "each write has its own revision");
    await retry(async () => {
      const hashes = await Promise.all(clients.map((client) => client.rpc("Maintenance", "HashKV", {})));
      assert.equal(new Set(hashes.map(({ hash, header }) => `${hash} at ${header.revision}`)).size, 1);
    }, 20000);
    for (const client of clients) {
      const { kvs } = await client.range({ key: Buffer.from("/crash/"), range_end: Buffer.from("/crash0"), serializable: true });
      const found = new Map(kvs.map(({ key, mod_revision }) => [key.toString(), mod_revision]));
      const lost = [...confirmed].filter(([key, revision]) => found.get(key) !== revision);
      assert.deepEqual(lost, []);
    }
  } catch (error) {
    error.message += members.map(({ name, errors }) => `\n${name}: ${errors.slice(-600)}`).join("");
    throw error;
  } finally { await cluster.close(); }
});

test("a single member leads without waiting for an election timeout", { timeout: 60000 }, async () => {
  const started = performance.now();
  const member = await native({ heartbeatMs: 5000, electionMinMs: 50000, electionMaxMs: 100000 });
  try {
    await member.client.put("key", "value");
    assert.ok(performance.now() - started < 4000);
  } finally { await member.close(); }
});

test("a running member locks its database as etcd does", { timeout: 60000 }, async () => {
  const member = await native(), file = join(member.directory, "data", "member", "snap", "db");
  const attempt = () => { const fd = openSync(file, "r+"); try { nativeBindings().lockDatabase(fd); } finally { closeSync(fd); } };
  try {
    await member.client.put("key", "value");
    assert.throws(attempt);
    await member.client.maintenance.defragment();
    assert.throws(attempt, "also after a defragmentation replaced the file");
    await member.server.close();
    attempt();
  } finally { await member.close(); }
});
