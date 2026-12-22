import assert from "node:assert/strict";
import test from "node:test";
import { op } from "../dist/index.js";
import { MvccStore } from "../dist/core/mvcc.js";
import { native, retry } from "./support.mjs";

test("metrics follow operations, leases, watches, and gRPC calls", { timeout: 20000 }, async () => {
  const instance = await native();
  const read = async () => (await fetch(instance.endpoint + "/metrics")).text();
  let watch;
  try {
    await instance.client.put("/one", "1");
    await instance.client.transaction().then(op.put("/two", "2"), op.put("/three", "3")).commit();
    await instance.client.get("/one");
    await instance.client.delete("/one");
    const lease = await instance.client.grantLease(30);
    await instance.client.keepAliveOnce(lease.id);
    await lease.revoke();
    watch = await instance.client.bidiStream("Watch", "Watch");
    const responses = watch[Symbol.asyncIterator]();
    watch.write({ create_request: { key: Buffer.from("/watch") } });
    assert.equal((await responses.next()).value.created, true);
    const active = await read();
    assert.match(active, /etcd_disk_wal_fsync_duration_seconds_count [1-9]\d*\n/);
    assert.match(active, /etcd_disk_backend_commit_duration_seconds_count [1-9]\d*\n/);
    assert.match(active, /etcd_server_leader_changes_seen_total [1-9]\d*\n/);
    assert.match(active, /etcd_server_proposals_failed_total 0\n/);
    assert.match(active, /process_cpu_seconds_total [\d.]+\n/);
    assert.match(active, /nodejs_heap_size_used_bytes \d+\n/);
    assert.match(active, /etcd_debugging_mvcc_watch_stream_total 1\n/);
    assert.match(active, /etcd_debugging_mvcc_watcher_total 1\n/);
    await instance.client.put("/watch", "value");
    assert.equal((await responses.next()).value.events.length, 1);
    watch.cancel();
    await retry(async () => {
      const metrics = await read();
      for (const line of [
        "etcd_mvcc_put_total 4", "etcd_mvcc_delete_total 1", "etcd_mvcc_txn_total 1",
        "etcd_debugging_mvcc_keys_total 3", "etcd_debugging_mvcc_events_total 1",
        "etcd_debugging_mvcc_watch_stream_total 0", "etcd_debugging_mvcc_watcher_total 0",
        "etcd_debugging_lease_granted_total 1", "etcd_debugging_lease_renewed_total 1",
        "etcd_debugging_lease_revoked_total 1",
        'grpc_server_handled_total{grpc_code="Canceled",grpc_method="Watch",grpc_service="etcdserverpb.Watch",grpc_type="bidi_stream"} 1',
      ]) assert.ok(metrics.includes(line + "\n"), line);
    }, 5000);
  } finally { watch?.cancel(); await instance.close(); }
});

test("the live key gauge survives updates, compaction, and restore", () => {
  const store = new MvccStore();
  const key = Buffer.from("key"), value = Buffer.from("value");
  store.put({ key, value });
  store.put({ key, value });
  assert.equal(store.keyCount, 1);
  store.delete({ key });
  assert.equal(store.keyCount, 0);
  store.compact(store.revision);
  const restored = new MvccStore();
  restored.restore(store.snapshot());
  assert.equal(restored.keyCount, 0);
  restored.put({ key, value });
  assert.equal(restored.keyCount, 1);
});
