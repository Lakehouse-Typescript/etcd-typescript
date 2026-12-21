import assert from "node:assert/strict";
import test from "node:test";
import { AutoCompactor, compactionSettings } from "../dist/server/compactor.js";

function clock() {
  let now = 0, id = 0;
  const tasks = new Map();
  return {
    now: () => now,
    schedule(callback, delay) {
      const key = ++id;
      tasks.set(key, { callback, at: now + delay });
      return { cancel: () => tasks.delete(key) };
    },
    async advance(duration) {
      const end = now + duration;
      while (true) {
        const next = [...tasks].sort((a, b) => a[1].at - b[1].at)[0];
        if (!next || next[1].at > end) break;
        tasks.delete(next[0]); now = next[1].at; next[1].callback();
        await new Promise((resolve) => setImmediate(resolve));
      }
      now = end;
    },
    get pending() { return tasks.size; },
  };
}

test("compaction settings follow duration and revision conventions", () => {
  assert.equal(compactionSettings("periodic", "0"), undefined);
  assert.deepEqual(compactionSettings("periodic", "2"), { mode: "periodic", retention: 7_200_000_000_000n });
  assert.deepEqual(compactionSettings("periodic", "1h30m"), { mode: "periodic", retention: 5_400_000_000_000n });
  assert.deepEqual(compactionSettings("revision", "1000"), { mode: "revision", retention: 1000n });
  for (const [mode, value] of [["other", "1"], ["periodic", ""], ["periodic", "-1s"], ["revision", "bad"]]) {
    assert.throws(() => compactionSettings(mode, value));
  }
});

test("periodic compaction samples the retention window", async () => {
  const time = clock(), compacted = [];
  let revision = 1n;
  const compactor = new AutoCompactor(compactionSettings("periodic", "100ms"), () => revision,
    async (value) => { compacted.push(value); }, time);
  compactor.start(); revision = 2n;
  await time.advance(100);
  assert.deepEqual(compacted, [1n]);
  await time.advance(100);
  assert.deepEqual(compacted, [1n, 2n]);
  compactor.stop();
  assert.equal(time.pending, 0);
});

test("revision compaction retries failures and skips unchanged revisions", async () => {
  const time = clock(), compacted = [];
  let revision = 10n, fail = true;
  const compactor = new AutoCompactor(compactionSettings("revision", "3"), () => revision, async (value) => {
    if (fail) { fail = false; throw new Error("unavailable"); }
    compacted.push(value);
  }, time);
  compactor.start();
  await time.advance(300_000);
  assert.deepEqual(compacted, []);
  await time.advance(600_000);
  assert.deepEqual(compacted, [7n]);
  revision = 15n;
  await time.advance(300_000);
  assert.deepEqual(compacted, [7n, 12n]);
  compactor.stop();
});
