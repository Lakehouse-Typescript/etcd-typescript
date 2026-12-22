import assert from "node:assert/strict";
import test from "node:test";
import { MvccStore } from "../dist/core/mvcc.js";
import { exceedsRequestLimit } from "../dist/raft/node.js";
import { featureGates, memberLocalAddress, resolveFeatures } from "../dist/server/features.js";
import { IntegrityMonitor } from "../dist/server/integrity.js";
import { RpcRouter } from "../dist/server/rpc.js";

test("feature gates follow release defaults and group settings", () => {
  const defaults = resolveFeatures();
  assert.equal(defaults.FastLeaseKeepAlive, true);
  assert.equal(defaults.TxnModeWriteWithSharedBuffer, true);
  assert.equal(defaults.InitialCorruptCheck, false);
  const gates = resolveFeatures(featureGates("AllAlpha=true,AllBeta=false,FastLeaseKeepAlive=true,LeaseCheckpoint=false,LeaseCheckpointPersist=false"));
  assert.equal(gates.InitialCorruptCheck, true);
  assert.equal(gates.CompactHashCheck, true);
  assert.equal(gates.FastLeaseKeepAlive, true);
  assert.equal(gates.TxnModeWriteWithSharedBuffer, false);
  assert.equal(gates.LeaseCheckpoint, false);
  assert.throws(() => resolveFeatures(featureGates("LeaseCheckpointPersist=true")), /requires LeaseCheckpoint/);
  assert.throws(() => featureGates("Unknown=true"), /Unrecognized/);
  assert.throws(() => featureGates("FastLeaseKeepAlive=maybe"), /Invalid/);
  assert.equal(resolveFeatures(featureGates("FastLeaseKeepAlive=0")).FastLeaseKeepAlive, false);
});

test("member address selection skips names and loopback addresses", () => {
  assert.equal(memberLocalAddress(["http://localhost:2380", "http://127.0.0.2:2380", "http://0.0.0.0:2380",
    "http://[::1]:2380", "http://192.0.2.1:2380"]), "192.0.2.1");
  assert.equal(memberLocalAddress(["http://[::]:2380", "http://[2001:db8::1]:2380"]), "2001:db8::1");
  assert.equal(memberLocalAddress(["http://localhost:2380"]), undefined);
});

test("priority lease revocations use the larger committed-index gap", () => {
  assert.equal(exceedsRequestLimit(10, 5010, false, false), false);
  assert.equal(exceedsRequestLimit(10, 5011, false, true), true);
  assert.equal(exceedsRequestLimit(10, 5011, true, false), true);
  assert.equal(exceedsRequestLimit(10, 10010, true, true), false);
  assert.equal(exceedsRequestLimit(10, 10011, true, true), true);
});

test("both transaction buffer modes preserve nested writes and reads", () => {
  for (const shared of [true, false]) {
    const store = new MvccStore(() => false, 128, shared);
    const key = Buffer.from("key"), value = Buffer.from("value");
    const result = store.txn({ success: [
      { request_put: { key, value } },
      { request_txn: { success: [{ request_range: { key } }] } },
    ] });
    assert.equal(result.responses[1].response_txn.responses[0].response_range.kvs[0].value.toString(), "value");
    assert.equal(store.range({ key }).kvs[0].value.toString(), "value");
    assert.equal(store.revision, 2n);
  }
});

function integrityFixture(remote, compactHashes = []) {
  const local = { revision: "8", hash_revision: "8", compact_revision: "3", hash: 123 };
  const members = ["1", ...remote.map((_value, i) => String(i + 2))].map((id) => ({ id }));
  const alarms = [];
  const raft = {
    id: "1", initialized: true, isLeader: true, configuration: { members },
    state: { mvcc: { revision: 8n, hash: () => local, compactHashes: () => compactHashes }, auth: { enabled: false } },
    linearizeLocal: async () => {},
    execute: async (operation) => { alarms.push(operation.entry.command.memberId); },
  };
  const transport = { peerHash: async (member) => {
    const result = remote[Number(member.id) - 2];
    if (!result) throw new Error("Unavailable");
    return { ...local, ...result };
  } };
  return { local, alarms, monitor: new IntegrityMonitor(raft, transport, true, true, 0, 60000, () => {}) };
}

test("initial integrity checks compare hashes at the same compact revision", async () => {
  const mismatch = integrityFixture([{ hash: 456 }]);
  await assert.rejects(mismatch.monitor.checkInitial(), /found data inconsistency with peers/);
  const differentCompaction = integrityFixture([{ hash: 456, compact_revision: "2" }, undefined]);
  await differentCompaction.monitor.checkInitial();
  const equal = integrityFixture([{ hash: 123 }]);
  await equal.monitor.checkInitial();
});

test("periodic and compaction checks raise alarms for inconsistent members", async () => {
  const periodic = integrityFixture([{ hash: 456 }]);
  await periodic.monitor.check();
  assert.deepEqual(periodic.alarms, ["2"]);
  const local = { revision: "8", hash_revision: "8", compact_revision: "3", hash: 123 };
  const majority = integrityFixture([{ hash: 123 }, { hash: 456 }], [local]);
  await majority.monitor.checkCompactions();
  assert.deepEqual(majority.alarms, ["3"]);
  const tie = integrityFixture([{ hash: 456 }], [local]);
  await tie.monitor.checkCompactions();
  assert.deepEqual(tie.alarms, ["0"]);
  const unavailable = integrityFixture([undefined], [local]);
  await unavailable.monitor.checkCompactions();
  assert.deepEqual(unavailable.alarms, []);
});

test("defragmentation changes health only when enabled and restores it on failure", async () => {
  const events = [];
  const raft = { isAvailable: true, onFatal() { return () => {}; }, defragment() { throw new Error("storage failure"); } };
  const router = new RpcRouter(raft, true);
  const unsubscribe = router.onHealthChange((serving) => events.push(serving));
  const task = router.defragment();
  assert.equal(router.serving, false);
  await assert.rejects(task, /storage failure/);
  assert.equal(router.serving, true);
  assert.deepEqual(events, [false, true]);
  unsubscribe();
  const defaultRouter = new RpcRouter(raft);
  await assert.rejects(defaultRouter.defragment(), /storage failure/);
  assert.equal(defaultRouter.serving, true);
});
