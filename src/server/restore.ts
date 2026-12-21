import { createHash, timingSafeEqual } from "node:crypto";
import { existsSync, mkdirSync, readdirSync } from "node:fs";
import { dirname } from "node:path";
import { int64 } from "../core/bytes.js";
import { decode, EtcdState, type StateSnapshot } from "../core/state.js";
import { RaftStorage } from "../raft/storage.js";
import { bootstrapWire } from "../raft/log-codec.js";
import type { LogEntry } from "../raft/types.js";
import { identityFor, type ClusterOptions } from "./config.js";
import { importEtcdSnapshot } from "../storage/import.js";

export interface RestoreOptions extends ClusterOptions {
  dataDir: string;
  walDir?: string;
  bumpRevision?: string | number | bigint;
  markCompacted?: boolean;
}

export function restoreSnapshot(bytes: Uint8Array, options: RestoreOptions): void {
  if (!options.dataDir) throw new Error("A new data directory is required");
  if (existsSync(options.dataDir) && readdirSync(options.dataDir).length) throw new Error("The data directory is not empty");
  if (options.walDir && existsSync(options.walDir)) throw new Error("The WAL directory already exists");
  const source = Buffer.from(bytes);
  if (source.length <= 32) throw new Error("Snapshot is incomplete");
  const data = source.subarray(0, -32), checksum = source.subarray(-32);
  if (!timingSafeEqual(createHash("sha256").update(data).digest(), checksum)) {
    throw new Error("Snapshot checksum does not match");
  }
  const decoded = data.length >= 20 && data.readUInt32LE(16) === 0xed0cdaed
    ? { format: "etcd-typescript-snapshot-v1", state: importEtcdSnapshot(data) }
    : decode<{ format: string; state: StateSnapshot }>(data);
  if (decoded.format !== "etcd-typescript-snapshot-v1" || !decoded.state) throw new Error("Unsupported snapshot format");
  const state = new EtcdState(128, 10, 0n);
  state.restore(decoded.state);
  const revision = state.mvcc.revision, bump = int64(options.bumpRevision);
  if (revision < 1n || bump < 0n || revision + bump >= 1n << 63n) throw new Error("Invalid snapshot revision");
  const restored = state.snapshot();
  restored.mvcc.revision = (revision + bump).toString();
  state.restore(restored);
  if (options.markCompacted && state.mvcc.compactRevision < state.mvcc.revision) {
    state.mvcc.compact(state.mvcc.revision);
  }
  const identity = identityFor(options);
  mkdirSync(dirname(options.dataDir), { recursive: true, mode: 0o700 });
  if (!existsSync(options.dataDir)) mkdirSync(options.dataDir, { mode: 0o700 });
  const storage = new RaftStorage(options.dataDir, identity, undefined, undefined, options.walDir);
  try {
    const members = [...identity.genesis.members].sort((a, b) => BigInt(a.id) < BigInt(b.id) ? -1 : 1);
    const entries: LogEntry[] = members.map((member, i) => ({ index: i + 1, term: 1,
      value: { kind: "noop" }, wire: bootstrapWire(member) }));
    storage.replace(1, entries, { term: 1, votedFor: null, commitIndex: entries.length });
    storage.checkpoint({ index: entries.length, term: 1, configuration: identity.genesis, state: state.snapshot() });
  } finally {
    storage.close();
  }
}
