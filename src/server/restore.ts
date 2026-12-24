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
import { EtcdServerError } from "../core/errors.js";

/** Options of `restoreSnapshot`. The cluster options describe the new cluster. */
export interface RestoreOptions extends ClusterOptions {
  /** The folder to create. It has to be missing or empty. */
  dataDir: string;
  /** A separate folder for the write-ahead log. It has to be missing. */
  walDir?: string | undefined;
  /** Raises the revision by this number, so that clients that watch or cache notice the change. */
  bumpRevision?: string | number | bigint | undefined;
  /** Marks all restored revisions as compacted, so that watches from before the snapshot fail instead of missing changes. Default: `false`. */
  markCompacted?: boolean | undefined;
}

/** Creates the data directory of a member from a snapshot. Do this for every member of the new cluster, then start it with the same name, peer addresses, and cluster token. */
export function restoreSnapshot(bytes: Uint8Array, options: RestoreOptions): void {
  if (!options.dataDir) throw new EtcdServerError("INVALID_OPTIONS", "A new data directory is required");
  if (existsSync(options.dataDir) && readdirSync(options.dataDir).length) throw new EtcdServerError("INVALID_OPTIONS", "The data directory is not empty");
  if (options.walDir && existsSync(options.walDir)) throw new EtcdServerError("INVALID_OPTIONS", "The WAL directory already exists");
  const source = Buffer.from(bytes);
  if (source.length <= 32) throw new EtcdServerError("INVALID_SNAPSHOT", "Snapshot is incomplete");
  const data = source.subarray(0, -32), checksum = source.subarray(-32);
  if (!timingSafeEqual(createHash("sha256").update(data).digest(), checksum)) {
    throw new EtcdServerError("INVALID_SNAPSHOT", "Snapshot checksum does not match");
  }
  let decoded: { format: string; state: StateSnapshot };
  try {
    decoded = data.length >= 20 && data.readUInt32LE(16) === 0xed0cdaed
      ? { format: "etcd-typescript-snapshot-v1", state: importEtcdSnapshot(data) }
      : decode<{ format: string; state: StateSnapshot }>(data);
  } catch (cause) { throw new EtcdServerError("INVALID_SNAPSHOT", "Snapshot cannot be read: " + (cause as Error).message, { cause }); }
  if (decoded.format !== "etcd-typescript-snapshot-v1" || !decoded.state) throw new EtcdServerError("INVALID_SNAPSHOT", "Unsupported snapshot format");
  const state = new EtcdState(128, 10, 0n);
  state.restore(decoded.state);
  const revision = state.mvcc.revision, bump = int64(options.bumpRevision);
  if (revision < 1n || bump < 0n || revision + bump >= 1n << 63n) throw new EtcdServerError("INVALID_SNAPSHOT", "Invalid snapshot revision");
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
    storage.create({ index: entries.length, term: 1, configuration: identity.genesis, state: state.snapshot() });
  } finally {
    void storage.close();
  }
}
