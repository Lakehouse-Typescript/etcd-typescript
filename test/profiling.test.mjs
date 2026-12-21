import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { gunzipSync } from "node:zlib";
import test from "node:test";
import { readFields, wireNumber } from "../dist/protocol/wire.js";
import { native } from "./support.mjs";

function profileTypes(data) {
  const fields = readFields(gunzipSync(data));
  const strings = fields.get(6).map((value) => value.toString());
  assert.equal(strings[0], "");
  return {
    types: fields.get(1).map((value) => {
      const type = readFields(value);
      return [strings[Number(wireNumber(type, 1))], strings[Number(wireNumber(type, 2))]];
    }),
    samples: fields.get(2) ?? [],
    locations: fields.get(4) ?? [],
  };
}

test("profiling is opt-in and exposes symbolized CPU and heap profiles", { timeout: 20000 }, async () => {
  const disabled = await native();
  let enabled;
  try {
    assert.equal((await fetch(disabled.endpoint + "/debug/pprof/")).status, 404);
    enabled = await native({ enablePprof: true });
    const base = enabled.endpoint + "/debug/pprof";
    assert.match(await (await fetch(base + "/")).text(), /href="profile"/);
    assert.match(await (await fetch(base + "/cmdline")).text(), /node/);
    assert.equal(await (await fetch(base + "/symbol", { method: "POST", body: "0x1" })).text(), "num_symbols: 0\n");
    assert.equal((await fetch(base + "/unknown")).status, 404);
    assert.equal((await fetch(base + "/heap?seconds=0")).status, 400);
    assert.equal((await fetch(base + "/heap?seconds=1&debug=1")).status, 400);
    assert.match(await (await fetch(base + "/heap?debug=1&gc=1")).text(), /Sampled heap allocations/);
    const retained = Array.from({ length: 30000 }, (_, index) => ({ index, value: "value-" + index }));
    const heap = profileTypes(Buffer.from(await (await fetch(base + "/heap")).arrayBuffer()));
    assert.deepEqual(heap.types, [["inuse_space", "bytes"]]);
    assert.ok(heap.samples.length > 0 && heap.locations.length > 0);
    const busy = setInterval(() => {
      let value = 0;
      for (let i = 0; i < 500000; i++) value += Math.sqrt(i);
      assert.ok(value > 0);
    }, 10);
    try {
      const profiling = fetch(base + "/profile?seconds=1");
      await delay(100);
      assert.equal((await fetch(base + "/profile?seconds=1")).status, 500);
      const response = await profiling;
      assert.equal(response.status, 200);
      const cpu = profileTypes(Buffer.from(await response.arrayBuffer()));
      assert.deepEqual(cpu.types, [["samples", "count"], ["cpu", "nanoseconds"]]);
      assert.ok(cpu.samples.length > 0 && cpu.locations.length > 0);
      assert.equal(retained.length, 30000);
    } finally { clearInterval(busy); }
  } finally {
    await enabled?.close();
    await disabled.close();
  }
});

test("closing one profiled server preserves profiling on another", { timeout: 20000 }, async () => {
  const first = await native({ enablePprof: true });
  let second;
  try {
    second = await native({ enablePprof: true });
    await first.close();
    assert.equal((await fetch(second.endpoint + "/debug/pprof/heap?debug=1")).status, 200);
  } finally {
    await second?.close();
    await first.close();
  }
});
