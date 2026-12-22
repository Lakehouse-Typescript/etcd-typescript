import assert from "node:assert/strict";
import { appendFileSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { identityFor } from "../dist/server/config.js";
import { encodeBytes, encodeVarints } from "../dist/protocol/wire.js";
import { Raft } from "../dist/raft/node.js";
import { bootstrapWire, encodeLogValue } from "../dist/raft/log-codec.js";
import { RaftStorage } from "../dist/raft/storage.js";
import { BoltReader, writeBolt } from "../dist/storage/bolt.js";
import { EtcdWal } from "../dist/storage/wal.js";

test("a cluster downgrade writes a snapshot before later entries are replayed", () => {
  const directory = mkdtempSync(join(tmpdir(), "etcd-downgrade-snapshot-")), identity = identityFor({});
  let storage, raft, wal;
  try {
    storage = new RaftStorage(directory, identity);
    const commands = [
      { kind: "clusterVersion", version: "3.7.0" },
      { kind: "clusterVersion", version: "3.6.0" },
      { kind: "put", request: { key: Buffer.from("after"), value: Buffer.from("downgrade") } },
    ];
    const entries = [{ index: 1, term: 1, value: { kind: "noop" }, wire: bootstrapWire(identity.genesis.members[0]) },
      ...commands.map((command, i) => {
        const value = { kind: "command", entry: { command } };
        return { index: i + 2, term: 1, value, wire: encodeLogValue(value, identity.genesis) };
      })];
    storage.replace(1, entries, { term: 1, votedFor: null, commitIndex: 4 });
    storage.close();
    const events = [];
    raft = new Raft({ directory, identity, transport: {}, log: (event, fields) => events.push({ event, fields }) });
    assert.equal(raft.state.versions.cluster, "3.6.0");
    assert.ok(events.some(({ event, fields }) => event === "raft.snapshot_saved" && fields["snapshot-index"] === 3));
    raft.close();
    wal = new EtcdWal(join(directory, "member", "wal"), identity);
    assert.equal(wal.latestSnapshot.index, 3);
    wal.close();
    raft = new Raft({ directory, identity, transport: {} });
    assert.equal(raft.state.versions.storage, "3.6.0");
    assert.equal(Buffer.from(raft.state.mvcc.range({ key: Buffer.from("after") }).kvs[0].value).toString(), "downgrade");
  } finally { raft?.close(); storage?.close(); wal?.close(); rmSync(directory, { recursive: true, force: true }); }
});

test("disk snapshots follow the configured entry count", () => {
  const directory = mkdtempSync(join(tmpdir(), "etcd-snapshot-count-"));
  const raft = new Raft({ directory, identity: identityFor({}), transport: {}, snapshotCount: 2 });
  try {
    const append = () => {
      const index = raft.lastIndex + 1, term = raft.hard.term;
      const entry = { index, term, value: { kind: "noop" }, wire: { type: 0, data: Buffer.alloc(0) } };
      raft.storage.replace(index, [entry], raft.hard);
      raft.entries.push(entry);
      raft.hard.commitIndex = index;
      raft.storage.hardState(raft.hard);
      raft.applyCommitted();
    };
    append();
    assert.equal(raft.snap, undefined);
    append();
    assert.equal(raft.snap.index, 3);
    append();
    append();
    assert.equal(raft.snap.index, 3);
    append();
    assert.equal(raft.snap.index, 6);
  } finally { raft.close(); rmSync(directory, { recursive: true, force: true }); }
});

test("forced recovery replaces the uncommitted WAL suffix", () => {
  const directory = mkdtempSync(join(tmpdir(), "etcd-force-suffix-")), identity = identityFor({});
  const storage = new RaftStorage(directory, identity);
  const value = { kind: "command", entry: { command: { kind: "put",
    request: { key: Buffer.from("/uncommitted"), value: Buffer.from("value") } } } };
  const entries = [
    { index: 1, term: 1, value: { kind: "noop" }, wire: bootstrapWire(identity.genesis.members[0]) },
    { index: 2, term: 1, value, wire: encodeLogValue(value, identity.genesis) },
  ];
  storage.replace(1, entries, { term: 1, votedFor: null, commitIndex: 1 });
  storage.close();
  let raft;
  try {
    for (const forceNewCluster of [true, false]) {
      raft = new Raft({ directory, identity, transport: {}, forceNewCluster });
      assert.equal(raft.state.mvcc.range({ key: Buffer.from("/uncommitted") }).kvs.length, 0);
      raft.close();
    }
  } finally { raft?.close(); rmSync(directory, { recursive: true, force: true }); }
});

test("Bolt preserves allocated pages and reports live pages", () => {
  const buckets = new Map([["key", [{ key: Buffer.from("key"), value: Buffer.from("value"), bucket: false }]]]);
  const compact = writeBolt(buckets), minimum = compact.length + 3 * 1024 * 1024;
  const padded = writeBolt(buckets, minimum), reader = new BoltReader(padded), size = reader.size();
  assert.ok(size.total >= minimum);
  assert.ok(size.used < size.total);
  assert.deepEqual(reader.bucket("key"), buckets.get("key"));
  assert.equal(new BoltReader(compact).size().total, compact.length);
});

test("large Bolt buckets round-trip across branch pages", { timeout: 30000 }, () => {
  const value = Buffer.alloc(32, 7);
  const entries = Array.from({ length: 120000 }, (_, index) => {
    const key = Buffer.alloc(4);
    key.writeUInt32BE(index);
    return { key, value, bucket: false };
  });
  const restored = new BoltReader(writeBolt(new Map([["key", entries]]))).bucket("key");
  assert.equal(restored.length, entries.length);
  for (const index of [0, 65535, 119999]) {
    assert.deepEqual(restored[index].key, entries[index].key);
    assert.deepEqual(restored[index].value, value);
  }
});

test("WAL truncation, snapshots and retention survive recovery", () => {
  const directory = mkdtempSync(join(tmpdir(), "etcd-wal-test-"));
  const identity = identityFor({});
  const hard = (commitIndex) => ({ term: 2, votedFor: identity.memberId, commitIndex });
  const entry = (index, term = 1) => ({ type: 0, term, index, data: Buffer.from(String(index)) });
  let wal;
  try {
    wal = new EtcdWal(directory, identity);
    wal.save(hard(0), 1, Array.from({ length: 5000 }, (_, i) => entry(i + 1)));
    wal.save(hard(5000), 4999, [entry(4999, 2), entry(5000, 2)]);
    assert.equal(wal.records.at(-1).term, 2);
    wal.saveSnapshot({ index: 5000, term: 2 }, hard(5000), false);
    for (let index = 5001; index <= 5008; index++) {
      wal.save(hard(index), index, [entry(index, 2)]);
      wal.saveSnapshot({ index, term: 2 }, hard(index), false);
    }
    wal.purge(2);
    assert.equal(readdirSync(directory).filter((name) => name.endsWith(".wal")).length, 2);
    wal.close();
    wal = new EtcdWal(directory, identity);
    assert.equal(wal.latestSnapshot.index, 5008);
    assert.deepEqual(wal.hard, hard(5008));
    assert.deepEqual(wal.records, []);
  } finally { wal?.close(); rmSync(directory, { recursive: true, force: true }); }
});

test("WAL recovery backs up incomplete final records and preserves valid entries", () => {
  const torn = Buffer.concat([encodeVarints([[1, 2n], [2, 1n]]), encodeBytes(3, Buffer.alloc(594))]);
  const tornHeader = Buffer.alloc(8);
  tornHeader.writeBigUInt64LE(BigInt(torn.length));
  for (const tail of [Buffer.from([1, 2, 3]), Buffer.from([64, 0, 0, 0, 0, 0, 0, 0, 1, 2, 3]),
    Buffer.concat([Buffer.from([0x58, 0x02, 0, 0, 0, 0, 0, 0]), Buffer.alloc(600)]),
    Buffer.concat([tornHeader, torn])]) {
    const directory = mkdtempSync(join(tmpdir(), "etcd-wal-repair-"));
    const identity = identityFor({}), hard = { term: 1, votedFor: null, commitIndex: 1 };
    const entry = { type: 0, term: 1, index: 1, data: Buffer.from("entry") };
    let wal;
    try {
      wal = new EtcdWal(directory, identity);
      wal.save(hard, 1, [entry]);
      wal.close();
      const path = join(directory, readdirSync(directory).find((name) => name.endsWith(".wal")));
      const valid = readFileSync(path);
      appendFileSync(path, tail);
      wal = new EtcdWal(directory, identity);
      assert.deepEqual(wal.hard, hard);
      assert.deepEqual(wal.records, [entry]);
      assert.deepEqual(readFileSync(path), valid);
      assert.deepEqual(readFileSync(path + ".broken"), Buffer.concat([valid, tail]));
      wal.save({ ...hard, commitIndex: 2 }, 2, [{ ...entry, index: 2 }]);
      wal.close();
      wal = new EtcdWal(directory, identity);
      assert.equal(wal.records.length, 2);
    } finally { wal?.close(); rmSync(directory, { recursive: true, force: true }); }
  }
});

test("WAL recovery rejects checksum corruption and incomplete earlier segments", () => {
  const directory = mkdtempSync(join(tmpdir(), "etcd-wal-corruption-"));
  const identity = identityFor({}), hard = { term: 1, votedFor: null, commitIndex: 1 };
  let wal;
  try {
    wal = new EtcdWal(directory, identity);
    wal.save(hard, 1, [{ type: 0, term: 1, index: 1, data: Buffer.from("entry") }]);
    wal.saveSnapshot({ index: 1, term: 1 }, hard, false);
    wal.close();
    const paths = readdirSync(directory).filter((name) => name.endsWith(".wal")).sort().map((name) => join(directory, name));
    const original = readFileSync(paths[0]);
    appendFileSync(paths[0], Buffer.from([1, 2, 3]));
    assert.throws(() => new EtcdWal(directory, identity), /Invalid WAL frame/);
    writeFileSync(paths[0], original);
    const final = readFileSync(paths.at(-1));
    let offset = 0, last;
    while (offset < final.length) {
      const frame = final.readBigUInt64LE(offset), size = Number(frame & 0x00ffffffffffffffn);
      last = { offset, size };
      offset += 8 + size + (Number(frame >> 56n) & 7);
    }
    const corrupt = Buffer.from(final);
    corrupt[last.offset + 8 + last.size - 1] ^= 1;
    writeFileSync(paths.at(-1), corrupt);
    assert.throws(() => new EtcdWal(directory, identity), /checksum/);
    assert.equal(readdirSync(directory).some((name) => name.endsWith(".broken")), false);
  } finally { wal?.close(); rmSync(directory, { recursive: true, force: true }); }
});

test("a failed backend load releases the member's WAL lock", () => {
  const directory = mkdtempSync(join(tmpdir(), "etcd-backend-recovery-"));
  const options = { directory, identity: identityFor({}), transport: {} };
  let raft;
  try {
    raft = new Raft(options);
    raft.close();
    const path = join(directory, "member", "snap", "db"), valid = readFileSync(path);
    writeFileSync(path, Buffer.alloc(100));
    assert.throws(() => new Raft(options), /Bolt/);
    writeFileSync(path, valid);
    raft = new Raft(options);
    assert.equal(raft.appliedIndex, 1);
  } finally { raft?.close(); rmSync(directory, { recursive: true, force: true }); }
});

test("snapshot retention preserves the newest files and unrelated data", () => {
  const directory = mkdtempSync(join(tmpdir(), "etcd-retention-test-"));
  const storage = new RaftStorage(directory, identityFor({}), 2, 2);
  try {
    const snap = join(directory, "member", "snap");
    for (let i = 1; i <= 4; i++) {
      const index = i.toString(16).padStart(16, "0");
      writeFileSync(join(snap, `0000000000000001-${index}.snap`), "snapshot");
      writeFileSync(join(snap, `${index}.snap.db`), "backend");
    }
    writeFileSync(join(snap, "keep.txt"), "keep");
    storage.purge();
    const names = readdirSync(snap);
    assert.equal(names.filter((name) => name.endsWith(".snap")).length, 2);
    assert.equal(names.filter((name) => name.endsWith(".snap.db")).length, 2);
    assert.ok(names.includes("keep.txt"));
    assert.ok(names.includes("0000000000000004.snap.db"));
  } finally { storage.close(); rmSync(directory, { recursive: true, force: true }); }
});
