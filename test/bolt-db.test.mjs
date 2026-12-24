import assert from "node:assert/strict";
import fs, { copyFileSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { BoltDb } from "../dist/storage/bolt-db.js";
import { BoltReader, writeBolt } from "../dist/storage/bolt.js";

const names = ["key", "meta", "random", "big"];

function random(seed) {
  return (n) => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return Math.floor(((t ^ (t >>> 14)) >>> 0) / 2 ** 32 * n);
  };
}

function open(path, type = "map") {
  const contents = new Map(names.map((name) => [name, new Map()]));
  const db = new BoltDb(path, (bucket, { key, value }) => contents.get(bucket).set(key.toString("latin1"), value.toString("latin1")), type);
  return { db, contents };
}

/** Random changes for some buckets. `next` is what the database holds after them. */
function change(model, rnd, sequence) {
  const next = new Map([...model].map(([name, entries]) => [name, new Map(entries)])), buckets = [];
  for (const name of names) {
    if (name !== "key" && !rnd(3)) continue;
    const entries = next.get(name), changes = new Map(), count = rnd(4) ? rnd(8) : rnd(name === "key" ? 800 : 200);
    if (!rnd(10)) for (const key of entries.keys()) if (rnd(20)) changes.set(key, undefined);
    for (let i = 0; i < count; i++) {
      const known = [...entries.keys()];
      const key = name === "key" ? String(++sequence.value).padStart(12, "0")
        : known.length && rnd(2) ? known[rnd(known.length)] : String.fromCharCode(...Array.from({ length: 1 + rnd(rnd(10) ? 12 : 1500) }, () => rnd(256)));
      const size = name === "big" ? rnd(40000) : rnd(200);
      changes.set(key, name !== "key" && !rnd(3) ? undefined : String.fromCharCode(rnd(256)).repeat(size));
    }
    const sorted = [...changes].sort(([a], [b]) => a < b ? -1 : 1);
    for (const [key, value] of sorted) if (value === undefined) entries.delete(key); else entries.set(key, value);
    buckets.push({ name, fill: name === "key" ? 0.9 : 0.5, changes: sorted.map(([key, value]) =>
      ({ key: Buffer.from(key, "latin1"), ...(value === undefined ? {} : { value: Buffer.from(value, "latin1") }) })) });
  }
  return { next, buckets };
}

/** The first difference, in a form that fits on a line. */
function difference(actual, expected) {
  for (const name of names) {
    const found = [...actual.get(name)], wanted = [...expected.get(name)].sort(([a], [b]) => a < b ? -1 : 1);
    const at = wanted.findIndex(([key, value], i) => found[i]?.[0] !== key || found[i][1] !== value);
    if (at >= 0 || found.length !== wanted.length) return `${name}: ${found.length} of ${wanted.length} entries, first difference at ${at}`;
  }
  return undefined;
}
const same = (actual, expected) => assert.equal(difference(actual, expected), undefined);

async function bytes(view) {
  const parts = [];
  for (let offset = 0; offset < view.size; offset += 65536) parts.push(await view.read(offset, Math.min(65536, view.size - offset)));
  return Buffer.concat(parts);
}

function workspace(action) {
  return async () => {
    const directory = mkdtempSync(join(tmpdir(), "etcd-bolt-"));
    try {
      const file = join(directory, "db");
      writeFileSync(file, writeBolt(new Map(names.map((name) => [name, []]))));
      await action(file, directory);
    } finally { rmSync(directory, { recursive: true, force: true }); }
  };
}

for (const type of ["map", "array"]) {
  test(`random transactions survive reopening with the ${type} freelist`, { timeout: 60000 }, workspace(async (file, directory) => {
    for (const seed of [1, 2, 3]) {
      const rnd = random(seed), sequence = { value: seed * 1e6 };
      let { db, contents: model } = open(file, type), view;
      try {
        for (let round = 0; round < 60; round++) {
          const { next, buckets } = change(model, rnd, sequence);
          if (rnd(2)) db.commitSync(buckets); else await db.commit(buckets);
          model = next;
          if (round % 20 === 5) view = { reader: db.view(), expected: model };
          if (round % 20 === 15) {
            // Ten later transactions leave an open view as it was.
            const copy = join(directory, "view");
            writeFileSync(copy, await bytes(view.reader));
            view.reader.close();
            const opened = open(copy, type);
            opened.db.close();
            same(opened.contents, view.expected);
          }
          if (round % 20 === 19) {
            const { total, used } = db.size;
            assert.ok(used <= total && fs.statSync(file).size >= total);
            db.close();
            const opened = open(file, type);
            same(opened.contents, model);
            assert.equal(opened.db.size.used, new BoltReader(fs.readFileSync(file)).size().used);
            db = opened.db;
          }
        }
      } finally { db.close(); }
    }
  }));
}

test("a crash at any write leaves the state before or after the transaction", { timeout: 60000 }, workspace(async (file, directory) => {
  const rnd = random(7), sequence = { value: 0 }, writev = fs.writevSync;
  let { db, contents: model } = open(file);
  for (let round = 0; round < 10; round++) {
    const { next, buckets } = change(model, rnd, sequence);
    db.commitSync(buckets);
    model = next;
  }
  db.close();
  let before = 0, after = 0;
  try {
    for (let round = 0; round < 6; round++) {
      const { next, buckets } = change(model, rnd, sequence);
      if (!buckets.some(({ changes }) => changes.length)) continue;
      for (let limit = 0, done = false; !done; limit++) {
        const copy = join(directory, "crash");
        copyFileSync(file, copy);
        const crashed = open(copy).db;
        let writes = 0, meta = false;
        fs.writevSync = (fd, buffers, offset) => {
          if (writes++ < limit) return writev(fd, buffers, offset);
          // Part of this write still reaches the disk.
          const data = Buffer.concat(buffers);
          meta = offset < 2 * 4096;
          fs.writeSync(fd, data, 0, rnd(meta ? 100 : data.length), offset);
          throw new Error("power failure");
        };
        syncBuiltinESMExports();
        try { crashed.commitSync(buckets); done = true; }
        catch (error) { assert.match(error.message, /power failure/); }
        fs.writevSync = writev;
        syncBuiltinESMExports();
        crashed.close();
        const { db: recovered, contents } = open(copy);
        // The recovered file can be changed again.
        recovered.commitSync([{ name: "meta", changes: [{ key: Buffer.from("later"), value: Buffer.from("value") }] }]);
        recovered.close();
        // Only the last write, of a meta page, makes the transaction count.
        if (done || (meta && difference(contents, next) === undefined)) { same(contents, next); after++; }
        else { same(contents, model); before++; }
      }
      const { db: current } = open(file);
      current.commitSync(buckets);
      current.close();
      model = next;
    }
  } finally {
    fs.writevSync = writev;
    syncBuiltinESMExports();
  }
  assert.ok(before > 6 && after > 3);
}));

test("space from deleted entries is used again", { timeout: 60000 }, workspace(async (file) => {
  const { db } = open(file), value = Buffer.alloc(1000, 1);
  const keys = Array.from({ length: 2000 }, (_, i) => Buffer.from(String(i).padStart(6, "0")));
  try {
    db.commitSync([{ name: "random", changes: keys.map((key) => ({ key, value })) }]);
    const first = db.size.total;
    for (let round = 0; round < 10; round++) {
      db.commitSync([{ name: "random", changes: keys.map((key) => ({ key })) }]);
      db.commitSync([{ name: "random", changes: keys.map((key) => ({ key, value })) }]);
    }
    assert.ok(db.size.total <= first * 2.5, `${first} grew to ${db.size.total}`);
  } finally { db.close(); }
}));
