import assert from "node:assert/strict";
import fs, { cpSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { services } from "../dist/protocol/schema.js";
import { encodeConfChange } from "../dist/raft/codec.js";
import { Raft } from "../dist/raft/node.js";
import { retry } from "./support.mjs";

// Load RPC descriptors before starting election timers, as the server does.
services();

const FAST = { heartbeatMs: 20, electionMinMs: 200, electionMaxMs: 400, strictReconfigCheck: false };
const ids = ["101", "102", "103"];
const member = (id) => ({ id, name: "m" + id, peerUrls: ["http://127.0.0.1:" + id], clientUrls: [], learner: false });
const put = (key, value = "v") => ({ kind: "apply", entry: { command: { kind: "put", request: { key: Buffer.from(key), value: Buffer.from(value) } } } });
const remove = (id) => ({ kind: "membership", change: { kind: "remove", id } });
const found = (raft, key) => raft.state.mvcc.range({ key: Buffer.from(key) }).kvs.length === 1;

/** Members in this process. Their messages pass through functions, so that a test can delay and drop them. */
class Cluster {
  nodes = new Map();
  down = new Set();
  snapshotMs = 0;
  lostAnswers = 0;
  events = [];
  root = mkdtempSync(join(tmpdir(), "etcd-ts-raft-"));
  /** Without a server, nothing else keeps the process running while a member waits. */
  running = setInterval(() => {}, 1000);

  transport(from) {
    const call = async (to, action) => {
      await delay(1);
      const node = this.nodes.get(to.id);
      if (!node || this.down.has(to.id) || this.down.has(from)) throw new Error("unreachable");
      return action(node);
    };
    return {
      vote: (to, request) => call(to, (node) => request.preVote ? node.receivePreVote(request) : node.receiveVote(request)),
      heartbeat: (to, request) => call(to, (node) => node.receiveHeartbeat(request.term, request.leaderId, request.commitIndex)),
      append: (to, request) => call(to, (node) => node.receiveAppend(request)),
      snapshot: async (to, request) => {
        const backend = await request.open();
        try {
          const data = await backend.view.read(0, backend.view.size);
          await delay(this.snapshotMs);
          await call(to, (node) => {
            if (node.needsSnapshot(request.term, backend.index)) writeFileSync(node.stagedPath(backend.index), data);
            return node.receiveSnapshot({ term: request.term, leaderId: request.leaderId, snapshot: { index: backend.index, term: backend.term } });
          });
        } finally { backend.view.close(); }
        if (this.lostAnswers-- > 0) throw new Error("The answer was lost");
        return { term: request.term, index: backend.index };
      },
      timeoutNow: (to, term, leader) => call(to, (node) => node.receiveTimeoutNow(term, leader)),
      forward: (to, operation) => call(to, (node) => node.accept(operation)),
    };
  }

  open(id, members = 1, options = {}, directory = join(this.root, id)) {
    const raft = new Raft({ directory, identity: { clusterId: "7", memberId: id, genesis: { members: ids.slice(0, members).map(member) } },
      transport: this.transport(id), log: (event) => this.events.push(event), ...FAST, ...options });
    this.nodes.set(id, raft);
    raft.start();
    return raft;
  }

  leader() {
    return retry(async () => {
      const raft = [...this.nodes].find(([id, node]) => node.isLeader && !this.down.has(id))?.[1];
      assert.ok(raft && raft.appliedIndex === raft.commitIndex && raft.termAt(raft.commitIndex) === raft.currentTerm, "no leader");
      return raft;
    });
  }

  async close() {
    await Promise.all([...this.nodes.values()].map((node) => node.close().catch(() => {})));
    rmSync(this.root, { recursive: true, force: true });
    clearInterval(this.running);
  }
}

function clusterTest(name, action) {
  test(name, { timeout: 60000 }, async () => {
    const cluster = new Cluster();
    try { await action(cluster); } finally { await cluster.close(); }
  });
}

/** Three members. One misses so many entries that it needs a snapshot, and the leader needs it because the third is gone. */
async function memberBehind(cluster, settings) {
  for (const id of ids) cluster.open(id, 3, { snapshotCount: 20, snapshotCatchupEntries: 0 });
  const leader = await cluster.leader(), [behind, gone] = ids.filter((id) => id !== leader.id);
  cluster.down.add(behind);
  for (let i = 0; i < 60; i++) await leader.execute(put("k" + i));
  await retry(async () => assert.ok(leader.logBase > 20));
  cluster.down.add(gone);
  await delay(100);
  Object.assign(cluster, settings);
  cluster.events.length = 0;
  cluster.down.delete(behind);
  return { leader, behind: cluster.nodes.get(behind) };
}

clusterTest("the leader stays while a snapshot takes longer than an election", async (cluster) => {
  const { leader, behind } = await memberBehind(cluster, { snapshotMs: 1500 }), term = leader.currentTerm;
  await retry(async () => assert.ok(behind.appliedIndex >= 60), 10000);
  await leader.execute(put("after"));
  assert.equal(leader.currentTerm, term);
  assert.ok(!cluster.events.includes("raft.quorum_lost"));
  assert.equal(cluster.events.filter((event) => event === "raft.snapshot_received").length, 1);
});

clusterTest("a snapshot whose answer is lost is not sent again", async (cluster) => {
  const { leader, behind } = await memberBehind(cluster, { lostAnswers: 1 });
  await leader.execute(put("after"));
  await retry(async () => assert.ok(found(behind, "after")));
  assert.equal(cluster.events.filter((event) => event === "raft.snapshot_received").length, 1);
});

clusterTest("a second change of the members waits until the first is applied", async (cluster) => {
  for (const id of ids) cluster.open(id, 3);
  const leader = await cluster.leader(), [first, second] = ids.filter((id) => id !== leader.id);
  await leader.execute(put("a"));
  const flush = leader.storage.flush.bind(leader.storage);
  let release;
  const stalled = new Promise((resolve) => { release = resolve; });
  leader.storage.flush = async () => { await stalled; return flush(); };
  const removal = leader.accept(remove(first));
  // The others commit the entry, while the leader does not have it on its own disk.
  await retry(async () => assert.ok(leader.commitIndex > leader.appliedIndex));
  await assert.rejects(leader.accept(remove(second)), /reconfiguration in progress/);
  // A change that another member proposes becomes an empty entry, like in etcd.
  leader.receiveProposal([{ type: 1, data: encodeConfChange({ type: 1, nodeId: second, context: Buffer.alloc(0), id: "9" }), index: 0, term: 0 }]);
  release();
  await removal;
  await leader.execute(put("b"));
  assert.deepEqual(leader.configuration.members.map(({ id }) => id).sort(), [leader.id, second].sort());
  assert.ok(cluster.events.includes("raft.reconfiguration_ignored"));
});

clusterTest("a write goes on when the only other member is removed before it confirms", async (cluster) => {
  for (const id of ids.slice(0, 2)) cluster.open(id, 2);
  const leader = await cluster.leader(), other = cluster.nodes.get(ids.find((id) => id !== leader.id));
  await leader.execute(put("a"));
  const append = other.receiveAppend.bind(other);
  other.receiveAppend = async (request) => {
    if (request.entries.some(({ value }) => value.kind === "command")) { cluster.down.add(other.id); throw new Error("gone"); }
    const reply = await append(request);
    if (request.entries.length) await delay(100);
    return reply;
  };
  const removal = leader.accept(remove(other.id));
  await delay(20);
  const write = leader.execute(put("b"));
  await removal;
  await Promise.race([write, delay(3000).then(() => assert.fail("The write still waits"))]);
});

clusterTest("a killed process keeps its last confirmed write with forceNewCluster", async (cluster) => {
  const raft = cluster.open("101");
  await cluster.leader();
  await raft.execute(put("first"));
  await delay(300);
  await raft.execute(put("last"));
  // The files as they are now are what a killed process leaves behind.
  const copy = join(cluster.root, "copy");
  cpSync(join(cluster.root, "101"), copy, { recursive: true });
  await raft.close();
  cluster.open("101", 1, { forceNewCluster: true }, copy);
  assert.ok(found(await cluster.leader(), "last"));
});

clusterTest("a compaction that a restart interrupted leaves no hash to compare", async (cluster) => {
  const options = { compactionBatchLimit: 20, compactionSleepIntervalMs: 50 };
  const compact = { kind: "apply", entry: { command: { kind: "compact", revision: "350" } } };
  let raft = cluster.open("101", 1, options);
  await cluster.leader();
  for (let i = 0; i < 400; i++) await raft.execute(put("k" + i % 10, "v" + i));
  await raft.execute(compact);
  await delay(150);
  await raft.flushBackend();
  await raft.close();
  raft = cluster.open("101", 1, options);
  assert.ok(raft.state.mvcc.finishedCompactRevision < 350n, "the compaction must not have finished");
  await raft.state.mvcc.waitCompaction();
  assert.deepEqual(raft.state.mvcc.compactHashes(), []);
  // The next one is complete again.
  await cluster.leader();
  await raft.execute({ kind: "apply", entry: { command: { kind: "compact", revision: "380" } } });
  await raft.state.mvcc.waitCompaction();
  assert.deepEqual(raft.state.mvcc.compactHashes().map(({ hash_revision }) => hash_revision), ["380"]);
});

clusterTest("a member stops when a defragmentation cannot make its new file durable", async (cluster) => {
  const raft = cluster.open("101");
  await cluster.leader();
  await raft.execute(put("a"));
  const { openSync } = fs;
  fs.openSync = (path, ...rest) => {
    if (String(path).endsWith(join("member", "snap"))) throw Object.assign(new Error("EMFILE: too many open files"), { code: "EMFILE" });
    return openSync(path, ...rest);
  };
  syncBuiltinESMExports();
  try { await assert.rejects(raft.defragment(), /storage failure/); }
  finally { fs.openSync = openSync; syncBuiltinESMExports(); }
  assert.equal(raft.isAvailable, false);
  await raft.close();
  cluster.open("101");
  assert.ok(found(await cluster.leader(), "a"));
});

clusterTest("a lagging member replays applied puts and transactions from retained wire bytes", async (cluster) => {
  for (const id of ids) cluster.open(id, 3, { electionMinMs: 1000, electionMaxMs: 2000 });
  const leader = await cluster.leader();
  const lagging = ids.find((id) => id !== leader.id);
  const follower = cluster.nodes.get(lagging);
  cluster.down.add(lagging);
  await leader.execute(put("plain", "one"));
  await leader.execute({ kind: "apply", entry: { command: { kind: "txn", request: {
    compare: [], success: [{ request_put: { key: Buffer.from("nested"), value: Buffer.from("two") } }], failure: [],
  } } } });
  assert.equal(found(follower, "plain"), false);
  cluster.down.delete(lagging);
  await retry(async () => {
    for (const [key, value] of [["plain", "one"], ["nested", "two"]]) {
      const result = follower.state.mvcc.range({ key: Buffer.from(key) });
      assert.equal(Buffer.from(result.kvs[0]?.value ?? []).toString(), value);
    }
  });
});
