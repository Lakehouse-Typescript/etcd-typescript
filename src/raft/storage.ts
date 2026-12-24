import { randomBytes } from "node:crypto";
import { closeSync, existsSync, fsync, mkdirSync, open, close, readdirSync, readFileSync, renameSync, unlinkSync, write, writeFileSync } from "node:fs";
import { join } from "node:path";
import { setImmediate as nextTurn } from "node:timers/promises";
import { promisify } from "node:util";
import { crc32c } from "../core/hash.js";
import { Histogram } from "../core/metrics.js";
import { nativeBindings } from "../core/native.js";
import type { EtcdState } from "../core/state.js";
import { encodeBytes, encodeVarints } from "../protocol/wire.js";
import { Backend, createFile, type Position } from "../storage/backend.js";
import type { BoltView } from "../storage/bolt-db.js";
import type { FreelistType } from "../storage/bolt.js";
import { exportEtcdSnapshot } from "../storage/export.js";
import { EtcdWal, syncDirectory } from "../storage/wal.js";
import { membershipSnapshot } from "../storage/v2-snapshot.js";
import { encodeSnapshot, type RaftConfState } from "./codec.js";
import { decodeLogEntry, encodeLogEntry } from "./log-codec.js";
import type { Configuration, HardState, LogEntry, NodeIdentity, Snapshot } from "./types.js";

export type { Position } from "../storage/backend.js";

const SLICE_MS = 5;
const openFile = promisify(open), closeFile = promisify(close), syncFile = promisify(fsync), writeFile = promisify(write);

/** The place of a Raft snapshot, and the cluster version that etcd's snapshot file records. */
export interface SnapshotPosition extends Position { clusterVersion?: string | undefined }
export interface LoadedState {
  hard: HardState;
  /** The state in the backend file. A new member has none. */
  applied?: Position;
  /** The entries that the WAL still has. They follow `base`. */
  entries: LogEntry[];
  base: { index: number; term: number };
  /** The last snapshot that the WAL knows. */
  snapshot?: { index: number; term: number };
}

function confState(config: Configuration): RaftConfState {
  return { voters: config.members.filter((m) => !m.learner).map((m) => m.id),
    learners: config.members.filter((m) => m.learner).map((m) => m.id), votersOutgoing: [], learnersNext: [], autoLeave: false };
}

const hex = (n: number): string => BigInt(n).toString(16).padStart(16, "0");

function snapshotFile(position: SnapshotPosition): { name: string; data: Buffer } {
  const bytes = encodeSnapshot({ data: membershipSnapshot(position.configuration, position.clusterVersion), index: position.index,
    term: position.term, configuration: confState(position.configuration) });
  return { name: `${hex(position.term)}-${hex(position.index)}.snap`,
    data: Buffer.concat([encodeVarints([[1, crc32c(bytes)]]), encodeBytes(2, bytes)]) };
}

/** Runs the steps with pauses, so that the member keeps answering. */
async function inSlices<T>(steps: Generator<void, T>): Promise<T> {
  let step = steps.next(), started = performance.now();
  while (!step.done) {
    if (performance.now() - started > SLICE_MS) { await nextTurn(); started = performance.now(); }
    step = steps.next();
  }
  return step.value;
}

/** The WAL and the backend file of one member. The operations that change the backend must not overlap. */
export class RaftStorage {
  readonly commitDuration = new Histogram(Array.from({ length: 14 }, (_, i) => 0.001 * 2 ** i));
  private readonly wal: EtcdWal;
  private readonly snapDirectory: string;
  private readonly dbPath: string;
  private backend: Backend | undefined;
  private purgeTimer: NodeJS.Timeout | undefined;

  constructor(directory: string, private readonly memberIdentity: NodeIdentity,
    private readonly maxSnapshots = 5, private readonly maxWals = 5, walDir?: string,
    private readonly unsafeNoFsync = false, private readonly memoryMlock = false,
    private readonly freelistType: FreelistType = "map") {
    nativeBindings();
    const walPath = walDir || join(directory, "member", "wal");
    if (existsSync(join(directory, "member.sqlite")) && !existsSync(walPath)) {
      throw new Error("This directory uses the earlier private storage format; export and restore its snapshot first");
    }
    const member = join(directory, "member");
    this.snapDirectory = join(member, "snap");
    this.dbPath = join(this.snapDirectory, "db");
    mkdirSync(this.snapDirectory, { recursive: true, mode: 0o700 });
    this.wal = new EtcdWal(walPath, memberIdentity, unsafeNoFsync);
  }

  private get backendOptions() { return { freelistType: this.freelistType, unsafeNoFsync: this.unsafeNoFsync, memoryMlock: this.memoryMlock }; }

  private openBackend(): Backend {
    const marker = this.wal.latestSnapshot.index;
    // A copy that was cut off leaves its temporary file.
    for (const name of readdirSync(this.snapDirectory)) {
      if (name === "db.tmp" || /\.snap(\.db)?\.tmp/.test(name)) unlinkSync(join(this.snapDirectory, name));
    }
    let backend = existsSync(this.dbPath) ? Backend.open(this.dbPath, this.backendOptions) : undefined;
    if (marker > (backend?.index ?? 0)) {
      backend?.close();
      const staged = this.stagedPath(marker);
      if (!existsSync(staged)) throw new Error("Etcd snapshot backend is missing");
      backend = Backend.open(staged, this.backendOptions);
      if (backend.index !== marker) { backend.close(); throw new Error("Etcd snapshot backend index does not match"); }
      this.moveIntoPlace(staged, backend);
    }
    return backend ?? Backend.create(this.dbPath, this.backendOptions);
  }

  private moveIntoPlace(staged: string, backend: Backend): void {
    renameSync(staged, this.dbPath);
    backend.moved(this.dbPath);
    syncDirectory(this.snapDirectory, this.unsafeNoFsync);
  }

  /** Opens the files, and fills the state with what the backend holds. */
  load(state: EtcdState): LoadedState {
    const backend = this.backend = this.openBackend(), { index, term } = backend, hard = this.wal.hard, marker = this.wal.latestSnapshot;
    const records = this.wal.records;
    let applied: Position | undefined;
    if (index) {
      applied = { index, term, configuration: backend.configuration() };
      backend.decode()(state);
      if (index > (records.at(-1)?.index ?? marker.index)) {
        // etcd can apply an entry before it is in the WAL. The new segment closes the gap.
        this.writeSnapshotFile({ ...applied, clusterVersion: state.versions.cluster });
        hard.commitIndex = index;
        hard.term = Math.max(hard.term, term);
        this.wal.saveSnapshot({ index, term, configuration: confState(applied.configuration) }, hard, false);
        return { hard, applied, entries: [], base: { index, term }, snapshot: { index, term } };
      }
      // etcd may persist the backend before a commit-only HardState is flushed.
      if (index > hard.commitIndex) { hard.commitIndex = index; this.wal.save(hard); }
    } else state.trackChanges();
    const lastTerm = records.at(-1)?.term ?? 0;
    // Entries come before the HardState of the same write, and the end of that write can be missing.
    if (lastTerm > hard.term) { hard.term = lastTerm; hard.votedFor = null; this.wal.save(hard); }
    const complete = records[0]?.index === marker.index + 1;
    const base = complete || !index ? { index: marker.index, term: marker.term } : { index, term };
    const entries = records.filter((entry) => entry.index > base.index).map((entry) => decodeLogEntry(entry));
    if (entries.length && entries[0]!.index !== base.index + 1) throw new Error("The WAL has a gap after entry " + base.index);
    return { hard, entries, base, ...(applied ? { applied } : {}), ...(marker.index ? { snapshot: { index: marker.index, term: marker.term } } : {}) };
  }

  identity(): NodeIdentity { return this.memberIdentity; }
  get fsyncDuration(): Histogram { return this.wal.fsyncDuration; }
  /** The Raft index of the state in the backend file. */
  get checkpointed(): number { return this.backend?.index ?? 0; }

  localSecret(): Buffer {
    const path = join(this.snapDirectory, "native-peer-secret");
    if (existsSync(path)) return readFileSync(path);
    const secret = randomBytes(32);
    writeFileSync(path, secret, { mode: 0o600, flag: "wx" });
    return secret;
  }

  // The log.

  /** The last entry that is on the disk. */
  get durableIndex(): number { return this.wal.durableIndex; }
  /** Whether something waits for `flush()` that the member must not confirm yet. */
  get mustSync(): boolean { return this.wal.mustSync; }
  get flushing(): boolean { return this.wal.flushing; }
  hardState(hard: HardState): void { this.wal.append(hard); this.wal.writeCommitIndex(); }
  append(from: number, entries: readonly LogEntry[], hard: HardState): void { this.wal.append(hard, from, entries.map(encodeLogEntry)); }
  flush(): Promise<void> { return this.wal.flush(); }
  flushSync(): void { this.wal.flushSync(); }
  replace(from: number, entries: readonly LogEntry[], hard: HardState): void { this.wal.save(hard, from, entries.map(encodeLogEntry)); }

  // The backend.

  private get current(): Backend { return this.backend ??= this.openBackend(); }

  /** Whether the file misses a part of the state. */
  stale(state: EtcdState, index: number): boolean { return index > this.checkpointed || this.current.stale(state); }

  private async timed<T>(operation: () => Promise<T>): Promise<T> {
    const started = performance.now();
    try { return await operation(); } finally { this.commitDuration.observe((performance.now() - started) / 1000); }
  }

  /** Writes what changed since the last call. It takes the state as it is now. */
  checkpoint(state: EtcdState, position: Position): Promise<void> {
    return this.timed(() => this.current.commit(state, position));
  }

  checkpointSync(state: EtcdState, position: Position): void {
    const started = performance.now();
    try { this.current.commitSync(state, position); } finally { this.commitDuration.observe((performance.now() - started) / 1000); }
  }

  /** Writes a whole state to a data directory that has no backend yet. */
  create(snapshot: Snapshot): void { createFile(this.dbPath, exportEtcdSnapshot(snapshot, 0, this.freelistType), this.unsafeNoFsync); }

  size(): { total: number; used: number } { return this.backend?.size ?? { total: 0, used: 0 }; }
  /** Keeps the file as it is now readable. The caller has to close it. */
  view(): BoltView { return this.current.view(); }
  /** The caller has to run the result, and to stop the member if that fails. */
  defragment(): Promise<() => void> { return inSlices(this.current.defragment()); }
  defragmentSync(): void {
    const steps = this.current.defragment();
    let step = steps.next();
    while (!step.done) step = steps.next();
    step.value();
  }
  hash(): Promise<number> { return inSlices(this.current.hash()); }

  // Snapshots.

  private writeSnapshotFile(position: SnapshotPosition): void {
    const { name, data } = snapshotFile(position);
    createFile(join(this.snapDirectory, name), data, this.unsafeNoFsync);
  }

  /** Notes in the WAL that the backend has everything up to this position. `flush()` writes the note. */
  async saveSnapshot(position: SnapshotPosition): Promise<void> {
    const { name, data } = snapshotFile(position), path = join(this.snapDirectory, name), fd = await openFile(path + ".tmp", "w", 0o600);
    try {
      let written = 0;
      while (written < data.length) written += (await writeFile(fd, data, written, data.length - written, written)).bytesWritten;
      if (!this.unsafeNoFsync) await syncFile(fd);
    } finally { await closeFile(fd); }
    renameSync(path + ".tmp", path);
    if (!this.unsafeNoFsync) {
      const directory = await openFile(this.snapDirectory, "r");
      try { await syncFile(directory); } finally { await closeFile(directory); }
    }
    this.noteSnapshot(position);
  }

  saveSnapshotSync(position: SnapshotPosition): void {
    this.writeSnapshotFile(position);
    this.noteSnapshot(position);
    this.wal.flushSync();
  }

  private noteSnapshot({ index, term, configuration }: SnapshotPosition): void {
    if (index <= this.wal.latestSnapshot.index) return;
    this.wal.appendSnapshot({ index, term, configuration: confState(configuration) });
  }

  /** Where the backend of a snapshot from another member is kept until it replaces the current one. */
  stagedPath(index: number): string { return join(this.snapDirectory, hex(index) + ".snap.db"); }
  stage(index: number, data: Buffer): void { createFile(this.stagedPath(index), data, this.unsafeNoFsync); }

  /** Reads and checks a staged backend without a change to the member. */
  openStaged(index: number, conf?: RaftConfState): StagedSnapshot {
    const path = this.stagedPath(index), backend = Backend.open(path, this.backendOptions);
    try {
      if (backend.index !== index) throw new Error("Etcd snapshot index does not match its backend");
      return { backend, configuration: backend.configuration(conf), restore: backend.decode() };
    } catch (error) { backend.close(); throw error; }
  }

  /** Replaces the backend and the log. After a crash in between, the next start finishes it. */
  install(staged: StagedSnapshot, position: SnapshotPosition, hard: HardState, keepSuffix: boolean): void {
    this.writeSnapshotFile(position);
    this.wal.saveSnapshot({ index: position.index, term: position.term, configuration: confState(position.configuration) }, hard, keepSuffix);
    this.moveIntoPlace(this.stagedPath(position.index), staged.backend);
    this.backend?.close();
    this.backend = staged.backend;
    for (const name of readdirSync(this.snapDirectory)) {
      const match = /^([0-9a-f]{16})\.snap\.db$/.exec(name);
      if (match && BigInt("0x" + match[1]!) < BigInt(position.index)) unlinkSync(join(this.snapDirectory, name));
    }
  }

  purge(): void {
    this.wal.purge(this.maxWals);
    if (!this.maxSnapshots) return;
    const names = readdirSync(this.snapDirectory);
    for (const pattern of [/^[0-9a-f]{16}-[0-9a-f]{16}\.snap$/, /^[0-9a-f]{16}\.snap\.db$/]) {
      const matching = names.filter((name) => pattern.test(name)).sort();
      for (const name of matching.slice(0, Math.max(0, matching.length - this.maxSnapshots))) {
        unlinkSync(join(this.snapDirectory, name));
      }
    }
  }

  startPurge(onError: (error: unknown) => void): void {
    const purge = () => { try { this.purge(); } catch (error) { onError(error); } };
    purge();
    this.purgeTimer = setInterval(purge, 30_000);
    this.purgeTimer.unref();
  }

  /** Closes the files, at once unless another thread still writes to them. */
  close(): Promise<void> {
    if (this.purgeTimer) clearInterval(this.purgeTimer);
    this.backend?.close();
    return this.wal.close();
  }
}

export interface StagedSnapshot { backend: Backend; configuration: Configuration; restore: (state: EtcdState) => void }
