import assert from "node:assert/strict";
import { getEventListeners } from "node:events";
import test from "node:test";
import { CompactedError, EtcdClient, EtcdError, RpcCode } from "../dist/index.js";
import { native, ports, reference, retry, url } from "./support.mjs";

async function nextResponse(iterator) {
  const result = await iterator.next();
  assert.equal(result.done, false);
  return result.value;
}

async function checkStreams(client) {
  await assert.rejects(client.bidiStream("KV", "Range"), /bidirectional/);
  const watches = await client.bidiStream("Watch", "Watch", { timeoutMs: 15000 });
  const watchResponses = watches[Symbol.asyncIterator]();
  try {
    for (const [key, id] of [["/stream/one", "101"], ["/stream/two", "102"]]) {
      watches.write({ create_request: { key: Buffer.from(key), watch_id: id } });
      const created = await nextResponse(watchResponses);
      assert.equal(created.created, true);
      assert.equal(created.watch_id, id);
    }
    await client.put("/stream/one", "first");
    await client.put("/stream/two", "second");
    for (const [id, value] of [["101", "first"], ["102", "second"]]) {
      const event = await nextResponse(watchResponses);
      assert.equal(event.watch_id, id);
      assert.equal(event.events[0].kv.value.toString(), value);
    }
    watches.write({ cancel_request: { watch_id: "101" } });
    const canceled = await nextResponse(watchResponses);
    assert.equal(canceled.watch_id, "101");
    assert.equal(canceled.canceled, true);
    watches.write({ progress_request: {} });
    assert.equal((await nextResponse(watchResponses)).watch_id, "-1");
  } finally { watches.cancel(); }

  const leases = [await client.grantLease(30), await client.grantLease(30)];
  const keepAlive = await client.bidiStream("Lease", "LeaseKeepAlive", { timeoutMs: 15000 });
  const leaseResponses = keepAlive[Symbol.asyncIterator]();
  try {
    for (const lease of leases) {
      keepAlive.write({ ID: lease.id });
      const response = await nextResponse(leaseResponses);
      assert.equal(response.ID, lease.id);
      assert.ok(BigInt(response.TTL) > 0n);
    }
  } finally {
    keepAlive.cancel();
    await Promise.all(leases.map((lease) => lease.revoke()));
  }

  const controller = new AbortController();
  const stream = await client.bidiStream("Watch", "Watch", { signal: controller.signal });
  stream.on("error", () => {});
  const status = new Promise((resolve) => stream.once("status", resolve));
  controller.abort();
  assert.equal((await status).code, 1);
  assert.equal(getEventListeners(controller.signal, "abort").length, 0);
}

for (const [name, start, skip] of [
  ["TypeScript", native, false],
  ["upstream", reference, !process.env.ETCD_REFERENCE_BINARY],
]) {
  test(`bidirectional client streams work with ${name}`, { timeout: 45000, skip }, async () => {
    const instance = await start();
    try { await checkStreams(instance.client); }
    finally { await instance.close(); }
  });

  test(`watches replay the compacted boundary on ${name}`, { timeout: 45000, skip }, async () => {
    const instance = await start();
    const read = async (revision) => {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 5000);
      try {
        for await (const response of instance.client.watch("/boundary", {
          startRevision: revision, previous: true, signal: controller.signal,
        })) {
          if (response.events?.length) return response.events[0];
        }
        throw new Error("Watch ended before the boundary event");
      } finally { clearTimeout(timer); controller.abort(); }
    };
    try {
      const first = (await instance.client.put("/boundary", "one")).header.revision;
      const put = (await instance.client.put("/boundary", "two")).header.revision;
      await instance.client.compact(put, true);
      const putEvent = await read(put);
      assert.equal(putEvent.type, "PUT");
      assert.equal(putEvent.kv.value.toString(), "two");
      assert.equal(putEvent.prev_kv, undefined);
      await assert.rejects(read(first), CompactedError);
      const deleted = (await instance.client.delete("/boundary")).header.revision;
      await instance.client.compact(deleted, true);
      const deleteEvent = await read(deleted);
      assert.equal(deleteEvent.type, "DELETE");
      assert.equal(deleteEvent.kv.mod_revision, deleted);
      assert.equal(deleteEvent.prev_kv, undefined);
    } finally { await instance.close(); }
  });

  test(`watches batch historical events across a compacted deletion on ${name}`, { timeout: 45000, skip }, async () => {
    const instance = await start();
    const controller = new AbortController(), timer = setTimeout(() => controller.abort(), 10000);
    try {
      await instance.client.put("/history", "old");
      const deleted = await instance.client.delete("/history");
      const updated = await instance.client.put("/history", "new");
      await instance.client.compact(deleted.header.revision, true);
      const replay = instance.client.watch("/history", {
        startRevision: deleted.header.revision, signal: controller.signal, previous: true,
      });
      try {
        const { value } = await replay.next();
        assert.deepEqual(value.events.map((event) => event.type), ["DELETE", "PUT"]);
        assert.equal(value.events[1].kv.value.toString(), "new");
        assert.equal(value.header.revision, updated.header.revision);
      } finally { await replay.return(); }
    } finally {
      clearTimeout(timer); controller.abort();
      await instance.close();
    }
  });

  test(`closing a client ends idle and paused watches on ${name}`, { timeout: 15000, skip }, async () => {
    const instance = await start();
    const client = new EtcdClient({ endpoints: [instance.endpoint] });
    const controller = new AbortController();
    try {
      const { header } = await instance.client.put("/close", "first");
      const options = { startRevision: header.revision, timeoutMs: 5000 };
      const idle = client.watch("/close", options);
      const paused = client.watch("/close", { ...options, as: "text", signal: controller.signal });
      assert.equal((await nextResponse(idle)).events[0].kv.value.toString(), "first");
      assert.equal((await nextResponse(paused)).events[0].kv.value, "first");
      const waiting = idle.next();
      client.close();
      client.close();
      await instance.client.put("/close", "after close");
      assert.equal((await waiting).done, true);
      assert.equal((await paused.next()).done, true);
      assert.equal(controller.signal.aborted, false);
      assert.equal(getEventListeners(controller.signal, "abort").length, 0);
      if (start === native) {
        await retry(async () => {
          const metrics = await (await fetch(instance.endpoint + "/metrics")).text();
          assert.match(metrics, /etcd_debugging_mvcc_watch_stream_total 0\n/);
          assert.match(metrics, /etcd_debugging_mvcc_watcher_total 0\n/);
        }, 3000);
      }
    } finally { controller.abort(); client.close(); await instance.close(); }
  });

  test(`watch deadlines close active streams on ${name}`, { timeout: 15000, skip }, async () => {
    const instance = await start();
    try {
      const put = await instance.client.put("/deadline", "value");
      const watch = instance.client.watch("/deadline", { startRevision: put.header.revision, timeoutMs: 1500 });
      assert.equal((await watch.next()).value.events[0].kv.value.toString(), "value");
      await assert.rejects(watch.next(), { status: RpcCode.DeadlineExceeded });
    } finally { await instance.close(); }
  });
}

test("closing during async watch decoding discards the in-flight result", { timeout: 10000 }, async () => {
  const instance = await native();
  const started = Promise.withResolvers(), release = Promise.withResolvers();
  try {
    const { header } = await instance.client.put("/decode", "1");
    const watch = instance.client.watch("/decode", {
      startRevision: header.revision,
      as: async (value) => { started.resolve(); await release.promise; return value; },
    });
    const waiting = watch.next();
    await started.promise;
    instance.client.close();
    release.resolve();
    assert.equal((await waiting).done, true);
  } finally { release.resolve(); await instance.close(); }
});

test("watch deadlines include connection retries", { timeout: 10000 }, async () => {
  const [port] = await ports(1);
  const client = new EtcdClient({ endpoints: [url(port)] });
  try {
    const watch = client.watch("/deadline", { timeoutMs: 200 });
    await assert.rejects(watch.next(), (error) => error instanceof EtcdError && error.status === RpcCode.DeadlineExceeded);
  } finally { client.close(); }
});
