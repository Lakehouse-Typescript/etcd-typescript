import assert from "node:assert/strict";
import { copyFileSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, truncateSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { identityFor } from "../dist/server/config.js";
import { EtcdWal } from "../dist/storage/wal.js";

const identity = identityFor({});
const hard = (commitIndex, term = 1) => ({ term, votedFor: identity.memberId, commitIndex });
const entry = (index, size = 20, term = 1) => ({ type: 0, term, index, data: Buffer.alloc(size, index) });

/** Opens a copy of the files, which is what a member finds after a crash. */
function recover(directory) {
  const copy = mkdtempSync(join(tmpdir(), "etcd-wal-copy-"));
  try {
    for (const name of readdirSync(directory)) copyFileSync(join(directory, name), join(copy, name));
    const wal = new EtcdWal(copy, identity), found = { hard: wal.hard, records: wal.records };
    wal.close();
    return found;
  } finally { rmSync(copy, { recursive: true, force: true }); }
}

function workspace(action) {
  return async () => {
    const directory = mkdtempSync(join(tmpdir(), "etcd-wal-flush-"));
    try { await action(directory); } finally { rmSync(directory, { recursive: true, force: true }); }
  };
}

test("entries become durable with one flush, and only then", workspace(async (directory) => {
  const wal = new EtcdWal(directory, identity);
  try {
    for (let index = 1; index <= 50; index++) wal.append(hard(0), index, [entry(index)]);
    assert.equal(wal.mustSync, true);
    assert.equal(wal.durableIndex, 0);
    assert.equal(recover(directory).records.length, 0);
    const syncs = wal.fsyncDuration.count ?? 0;
    const flushing = wal.flush();
    assert.equal(wal.flushing, true);
    // What arrives during the flush waits for the next one.
    wal.append(hard(0), 51, [entry(51)]);
    await assert.rejects(wal.flush(), /already being written/);
    await flushing;
    assert.equal(wal.durableIndex, 50);
    assert.equal(wal.mustSync, true);
    assert.equal(recover(directory).records.length, 50);
    await wal.flush();
    assert.equal(wal.durableIndex, 51);
    assert.equal(wal.mustSync, false);
    assert.ok((wal.fsyncDuration.count ?? 0) - syncs <= 2);
  } finally { await wal.close(); }
}));

test("entries replaced during a flush are durable only after the next one", workspace(async (directory) => {
  const wal = new EtcdWal(directory, identity);
  try {
    wal.append(hard(0), 1, Array.from({ length: 10 }, (_, i) => entry(i + 1, 20000)));
    const flushing = wal.flush();
    wal.append(hard(0, 2), 6, [entry(6, 20, 2)]);
    await flushing;
    assert.equal(wal.durableIndex, 5);
    await wal.flush();
    assert.equal(wal.durableIndex, 6);
    const { records } = recover(directory);
    assert.deepEqual(records.map(({ index, term }) => [index, term]), [[1, 1], [2, 1], [3, 1], [4, 1], [5, 1], [6, 2]]);
  } finally { await wal.close(); }
}));

test("a synchronous flush completes one that is under way", workspace(async (directory) => {
  const wal = new EtcdWal(directory, identity);
  try {
    wal.append(hard(0), 1, [entry(1, 1_000_000)]);
    const flushing = wal.flush();
    wal.save(hard(1), 2, [entry(2)]);
    assert.equal(wal.durableIndex, 2);
    assert.equal(recover(directory).records.length, 2);
    await flushing;
    assert.equal(wal.durableIndex, 2);
    assert.deepEqual(recover(directory).hard, hard(1));
  } finally { await wal.close(); }
}));

test("a log cut off at any byte keeps a prefix of its entries", { timeout: 60000 }, workspace(async (directory) => {
  const wal = new EtcdWal(directory, identity);
  const [name] = readdirSync(directory).filter((file) => file.endsWith(".wal"));
  const end = () => { const data = readFileSync(join(directory, name)); let last = data.length; while (last && !data[last - 1]) last--; return last; };
  const start = end();
  for (let index = 1; index <= 8; index++) wal.save(hard(index - 1), index, [entry(index, 30 + index)]);
  await wal.close();
  const data = readFileSync(join(directory, name)).subarray(0, end()), copy = join(directory, "cut");
  let last = 0;
  for (let length = start; length <= data.length; length++) {
    mkdirSync(copy, { recursive: true });
    writeFileSync(join(copy, name), data.subarray(0, length));
    const recovered = new EtcdWal(copy, identity), { records } = recovered;
    recovered.close();
    assert.deepEqual(records.map(({ index }) => index), records.map((_, i) => i + 1));
    assert.ok(records.length >= last, `${records.length} entries at byte ${length}`);
    last = records.length;
    rmSync(copy, { recursive: true });
  }
  assert.equal(last, 8);
}));

test("a power failure in reserved space keeps the entries before it", { timeout: 60000 }, workspace(async (directory) => {
  const wal = new EtcdWal(directory, identity);
  const [name] = readdirSync(directory).filter((file) => file.endsWith(".wal")), path = join(directory, name);
  const ends = [];
  assert.equal(statSync(path).size, 64_000_000);
  for (let index = 1; index <= 6; index++) { wal.save(hard(index - 1), index, [entry(index, 1500)]); ends.push(wal.offset); }
  await wal.close();
  assert.equal(statSync(path).size, ends.at(-1), "a clean end gives the space back");
  const data = readFileSync(path), copy = join(directory, "cut");
  // A disk writes whole sectors, and what follows still reads as zeros.
  for (let length = Math.ceil(ends[0] / 512) * 512; length < data.length; length += 512) {
    mkdirSync(copy, { recursive: true });
    writeFileSync(join(copy, name), data.subarray(0, length));
    truncateSync(join(copy, name), 64_000_000);
    let recovered = new EtcdWal(copy, identity);
    const complete = ends.filter((end) => end <= length).length;
    assert.ok(recovered.records.length === complete || recovered.records.length === complete + 1, `${recovered.records.length} entries at ${length}`);
    const next = recovered.records.length + 1;
    recovered.save(hard(next), next, [entry(next)]);
    recovered.close();
    recovered = new EtcdWal(copy, identity);
    assert.equal(recovered.records.at(-1).index, next);
    recovered.close();
    rmSync(copy, { recursive: true });
  }
}));

test("full segments are rotated, and removed after a snapshot", { timeout: 60000 }, workspace(async (directory) => {
  const wal = new EtcdWal(directory, identity);
  const segments = () => readdirSync(directory).filter((file) => file.endsWith(".wal"));
  try {
    for (let index = 1; index <= 40; index++) {
      wal.append(hard(index - 1), index, [entry(index, 5_000_000)]);
      await wal.flush();
    }
    assert.ok(segments().length >= 3);
    for (const name of segments()) assert.ok(statSync(join(directory, name)).size < 80_000_000);
    assert.equal(recover(directory).records.length, 40);
    wal.appendSnapshot({ index: 40, term: 1 });
    await wal.flush();
    wal.purge(1);
    assert.equal(segments().length, 1);
  } finally { await wal.close(); }
  const again = new EtcdWal(directory, identity);
  assert.equal(again.latestSnapshot.index, 40);
  assert.deepEqual(again.records, []);
  again.close();
}));

test("replay crosses read windows and skips unused segment space", workspace(async (directory) => {
  const wal = new EtcdWal(directory, identity);
  const entries = [entry(1, 262000), entry(2, 4096), entry(3, 310000), entry(4, 17)];
  try {
    wal.append(hard(0), 1, entries);
    await wal.flush();
  } finally { await wal.close(); }
  const segment = readdirSync(directory).find((name) => name.endsWith(".wal"));
  truncateSync(join(directory, segment), 2 * 1024 * 1024);
  const reopened = new EtcdWal(directory, identity);
  try { assert.deepEqual(reopened.records, entries); } finally { await reopened.close(); }
}));

test("a corrupt length cannot silently remove complete WAL records", workspace(async (directory) => {
  const wal = new EtcdWal(directory, identity);
  const starts = [];
  for (let i = 1; i <= 100; i++) {
    starts.push(wal.offset);
    wal.save(hard(i), i, [entry(i, 128)]);
  }
  await wal.close();
  const path = join(directory, readdirSync(directory).find((name) => name.endsWith(".wal")));
  const intact = readFileSync(path);
  for (const at of [starts[50], starts[95]]) {
    for (const bit of [null, 16n, 32n]) {
      const damaged = Buffer.from(intact);
      damaged.writeBigUInt64LE(bit === null ? 0n : damaged.readBigUInt64LE(at) ^ (1n << bit), at);
      writeFileSync(path, damaged);
      assert.throws(() => new EtcdWal(directory, identity), /Invalid WAL frame/);
      assert.deepEqual(readFileSync(path), damaged);
      assert.equal(readdirSync(directory).some((name) => name.endsWith(".broken")), false);
    }
  }
  writeFileSync(path, intact);
  const reopened = new EtcdWal(directory, identity);
  try { assert.equal(reopened.hard.commitIndex, 100); } finally { await reopened.close(); }
}));
