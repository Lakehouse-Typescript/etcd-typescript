import assert from "node:assert/strict";
import { join } from "node:path";
import test from "node:test";
import { createEtcdServer } from "../dist/server/index.js";
import { decodeInternalRequest, encodeLeaseCheckpoint } from "../dist/raft/requests.js";
import { importEtcdSnapshot } from "../dist/storage/import.js";
import { native, retry } from "./support.mjs";

async function leaseFromSnapshot(client, id) {
  const chunks = [];
  for await (const chunk of client.maintenance.snapshot()) chunks.push(chunk.blob);
  const bytes = Buffer.concat(chunks);
  return importEtcdSnapshot(bytes.subarray(0, -32)).leases.leases.find((lease) => lease.id === id);
}

test("lease checkpoint requests round-trip through the etcd wire format", () => {
  const checkpoints = [{ id: "123", remaining: "42" }, { id: "-10", remaining: "0" }];
  const decoded = decodeInternalRequest(encodeLeaseCheckpoint(checkpoints, "456"));
  assert.deepEqual(decoded, { kind: "checkpoint", id: "456", checkpoints });
});

test("checkpoints survive restart and renewal clears them", { timeout: 20000 }, async () => {
  const instance = await native({ leaseCheckpoint: true, leaseCheckpointIntervalMs: 1000 });
  let restarted;
  try {
    const lease = await instance.client.grantLease(15, "123");
    let checkpoint;
    await retry(async () => {
      checkpoint = (await leaseFromSnapshot(instance.client, lease.id))?.checkpoint;
      assert.ok(checkpoint && BigInt(checkpoint) < 15n);
    }, 6000);
    await instance.server.close();
    restarted = createEtcdServer({ dataDir: join(instance.directory, "data"), listenClientUrls: [instance.endpoint],
      listenPeerUrl: instance.peer, leaseCheckpoint: true, leaseCheckpointIntervalMs: 1000 });
    await restarted.start();
    await restarted.waitForReady();
    const restored = await leaseFromSnapshot(instance.client, lease.id);
    assert.ok(restored?.checkpoint);
    assert.ok(BigInt((await instance.client.leaseTimeToLive(lease.id)).TTL) <= BigInt(checkpoint) + 1n);
    assert.equal(await instance.client.keepAliveOnce(lease.id), "15");
    assert.equal((await leaseFromSnapshot(instance.client, lease.id))?.checkpoint, undefined);
  } finally {
    await restarted?.close();
    await instance.close();
  }
});

test("the leader measures lease time independently of wall clock corrections", { timeout: 15000 }, async () => {
  const instance = await native();
  const wallTime = Date.now;
  try {
    const lease = await instance.client.grantLease(60, "321");
    for (const shift of [70000, -70000]) {
      Date.now = () => wallTime() + shift;
      const { TTL } = await instance.client.leaseTimeToLive(lease.id);
      assert.ok(Number(TTL) > 45 && Number(TTL) <= 60, `remaining TTL ${TTL}`);
      assert.equal(await instance.client.keepAliveOnce(lease.id), "60");
    }
  } finally {
    Date.now = wallTime;
    await instance.close();
  }
});
