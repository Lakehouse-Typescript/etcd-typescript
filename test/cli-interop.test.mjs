import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { createInterface } from "node:readline";
import test from "node:test";
import { promisify } from "node:util";
import { native, retry } from "./support.mjs";

const etcdctl = process.env.ETCDCTL_REFERENCE_BINARY;
const etcdutl = process.env.ETCDUTL_REFERENCE_BINARY;

function jsonCommand(endpoint, args) {
  const env = { ...process.env, ETCDCTL_API: "3" };
  for (const key of Object.keys(env)) if (key.startsWith("ETCDCTL_") && key !== "ETCDCTL_API") delete env[key];
  const child = spawn(etcdctl, ["--endpoints=" + endpoint, "--write-out=json", ...args], { env, stdio: ["ignore", "pipe", "pipe"] });
  const lines = createInterface({ input: child.stdout });
  const exited = once(child, "exit");
  const deadline = setTimeout(() => child.kill("SIGKILL"), 20000);
  deadline.unref();
  child.once("exit", () => clearTimeout(deadline));
  let stderr = "";
  child.stderr.on("data", (chunk) => { stderr += chunk; });
  return { child, lines, exited, async stop() {
    if (child.exitCode !== null || child.signalCode !== null) return;
    child.kill("SIGINT");
    const timer = setTimeout(() => child.kill("SIGKILL"), 3000);
    try { await exited; } finally { clearTimeout(timer); lines.close(); }
  }, get stderr() { return stderr; } };
}

test("upstream watch and election clients interoperate with the server", { skip: !etcdctl, timeout: 45000 }, async () => {
  const instance = await native();
  let watch, campaign, observer, session, acquired;
  const controller = new AbortController();
  try {
    const first = await instance.client.put("/cli/watch/key", "one");
    await instance.client.put("/cli/watch/key", "two");
    await instance.client.delete("/cli/watch/key");
    watch = jsonCommand(instance.endpoint, ["watch", "/cli/watch/", "--prefix", "--prev-kv", "--rev=" + first.header.revision]);
    const events = [];
    for await (const line of watch.lines) {
      events.push(...(JSON.parse(line).Events ?? []));
      if (events.length === 3) await instance.client.put("/cli/watch/key", "live");
      if (events.length >= 4) break;
    }
    assert.deepEqual(events.map((event) => [event.type ?? 0, Buffer.from(event.kv.value ?? "", "base64").toString()]),
      [[0, "one"], [0, "two"], [1, ""], [0, "live"]]);
    assert.equal(Buffer.from(events[2].prev_kv.value, "base64").toString(), "two");
    await watch.stop();

    campaign = jsonCommand(instance.endpoint, ["elect", "/cli/election", "go"]);
    for await (const line of campaign.lines) {
      assert.equal(Buffer.from(JSON.parse(line).kvs[0].value, "base64").toString(), "go");
      break;
    }
    observer = jsonCommand(instance.endpoint, ["elect", "/cli/election", "--listen"]);
    let firstObserved;
    const initial = new Promise((resolve) => { firstObserved = resolve; });
    const observed = (async () => {
      const values = [];
      for await (const line of observer.lines) {
        const value = JSON.parse(line).kvs[0]?.value;
        if (value) {
          values.push(Buffer.from(value, "base64").toString());
          firstObserved(values[0]);
        }
        if (values.includes("typescript")) return values;
      }
      firstObserved(undefined);
      return values;
    })();
    assert.equal(await initial, "go");
    session = await instance.client.session(15);
    const election = instance.client.election("/cli/election", session);
    acquired = election.campaign("typescript", { signal: controller.signal });
    void acquired.catch(() => undefined);
    await retry(async () => assert.equal((await instance.client.getPrefix("/cli/election/")).kvs.length, 2), 10000);
    await campaign.stop();
    await acquired;
    assert.equal((await election.leader()).value.toString(), "typescript");
    assert.deepEqual(await observed, ["go", "typescript"]);
    await election.resign();
  } finally {
    controller.abort();
    await Promise.all([watch?.stop(), campaign?.stop(), observer?.stop()]);
    await acquired?.catch(() => undefined);
    try { await session?.close(); } finally { await instance.close(); }
  }
});

test("upstream etcdctl operates against the TypeScript server", { skip: !etcdctl, timeout: 90000 }, async () => {
  const instance = await native();
  const env = { ...process.env, ETCDCTL_API: "3" };
  for (const key of Object.keys(env)) if (key.startsWith("ETCDCTL_") && key !== "ETCDCTL_API") delete env[key];
  const run = (args, { json = true, input, user } = {}) => new Promise((resolve, reject) => {
    const child = execFile(etcdctl, ["--endpoints=" + instance.endpoint, "--command-timeout=8s",
      ...(json ? ["--write-out=json"] : []), ...(user ? ["--user=" + user] : []), ...args],
    { env, timeout: 12000 }, (error, stdout, stderr) => {
      if (error) { reject(new Error(stderr || error.message, { cause: error })); return; }
      try { resolve(json ? JSON.parse(stdout) : stdout); } catch (parseError) { reject(parseError); }
    });
    child.stdin.end(input ?? "");
  });
  try {
    await run(["put", "/cli/key", "value"]);
    const result = await run(["get", "/cli/key"]);
    assert.equal(Buffer.from(result.kvs[0].value, "base64").toString(), "value");
    await run(["txn"], { input: '\nput /cli/txn "transaction"\n\n\n' });
    assert.equal(Buffer.from((await run(["get", "/cli/txn"])).kvs[0].value, "base64").toString(), "transaction");
    const grant = await run(["lease", "grant", "30"], { json: false });
    const lease = grant.match(/lease ([0-9a-f]+) granted/i)?.[1];
    assert.ok(lease, grant);
    await run(["put", "/cli/lease", "temporary", "--lease=" + lease]);
    const ttl = await run(["lease", "timetolive", lease, "--keys"]);
    assert.equal(Buffer.from(ttl.keys[0], "base64").toString(), "/cli/lease");
    await run(["lease", "keep-alive", "--once", lease]);
    await run(["lease", "revoke", lease]);
    assert.equal((await run(["get", "/cli/lease"])).count ?? 0, 0);
    assert.equal((await run(["member", "list"])).members.length, 1);
    const locked = await run(["lock", "/cli/lock", "--", process.execPath, "-e",
      "process.stdout.write(process.env.ETCD_LOCK_KEY)"], { json: false });
    assert.ok(locked.startsWith("/cli/lock/"));
    assert.equal((await run(["endpoint", "status"])).length, 1);
    assert.equal((await run(["endpoint", "health"])).length, 1);
    assert.equal((await run(["endpoint", "hashkv"])).length, 1);
    await run(["defrag"], { json: false });
    const snapshot = join(instance.directory, "backup.snap");
    await run(["snapshot", "save", snapshot], { json: false });
    assert.ok((await readFile(snapshot)).length > 32);
    if (etcdutl) {
      const { stdout } = await promisify(execFile)(etcdutl, ["snapshot", "status", snapshot, "--write-out=json"]);
      assert.ok(JSON.parse(stdout).revision > 1);
    }
    await run(["user", "add", "root", "--new-user-password=local-test-password", "--interactive=false"]);
    await run(["user", "grant-role", "root", "root"]);
    await run(["auth", "enable"], { json: false });
    assert.equal(Buffer.from((await run(["get", "/cli/key"], { user: "root:local-test-password" })).kvs[0].value, "base64").toString(), "value");
    await run(["auth", "disable"], { json: false, user: "root:local-test-password" });
  } finally { await instance.close(); }
});
