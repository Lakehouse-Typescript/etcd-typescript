import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { serverLogger } from "../dist/server/logging.js";

test("snapshot logs describe completed disk writes and transfers", () => {
  const directory = mkdtempSync(join(tmpdir(), "etcd-snapshot-log-")), output = join(directory, "server.log");
  try {
    const log = serverLogger({ outputs: [output] });
    log("raft.snapshot_saved", { "snapshot-index": 12 });
    log("raft.snapshot_sent", { "snapshot-index": 12, "remote-peer-id": "ab" });
    const events = readFileSync(output, "utf8").trim().split("\n").map((line) => JSON.parse(line));
    assert.deepEqual(events.map(({ level, msg }) => [level, msg]), [
      ["info", "saved snapshot to disk"], ["info", "sent database snapshot"],
    ]);
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test("server logging honors levels, formats and file outputs", () => {
  const directory = mkdtempSync(join(tmpdir(), "etcd-logging-")), output = join(directory, "server.log");
  try {
    const log = serverLogger({ level: "warn", outputs: [output] });
    log("server.started", {});
    log("raft.quorum_lost", { term: 4 });
    log("storage.checkpoint_failed", { error: "write failed" });
    const lines = readFileSync(output, "utf8").trim().split("\n").map(JSON.parse);
    assert.deepEqual(lines.map(({ level, msg }) => [level, msg]),
      [["warn", "raft.quorum_lost"], ["error", "storage.checkpoint_failed"]]);
    assert.equal(lines[0].term, 4);
    assert.match(lines[0].caller, /logging\.test\.mjs:\d+$/);
    log("grpc.request_slow", {});
    assert.equal(JSON.parse(readFileSync(output, "utf8").trim().split("\n").at(-1)).msg, "request stats");
    serverLogger({ level: "debug", format: "console", outputs: [output] })("raft.leader", { term: 5 });
    assert.match(readFileSync(output, "utf8"), /DEBUG\t\s*raft.leader/);
    assert.throws(() => serverLogger({ level: "verbose" }), /log level/);
    assert.throws(() => serverLogger({ format: "xml" }), /log format/);
    assert.throws(() => serverLogger({ logger: "other" }), /logger/);
  } finally { rmSync(directory, { recursive: true, force: true }); }
});
