import { randomBytes } from "node:crypto";
import { closeSync, existsSync, fsyncSync, mkdirSync, openSync, readdirSync, readFileSync, renameSync, unlinkSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { crc32c } from "../core/hash.js";
import { Histogram } from "../core/metrics.js";
import { nativeBindings } from "../core/native.js";
import { encodeBytes, encodeVarints } from "../protocol/wire.js";
import { BoltReader, type FreelistType } from "../storage/bolt.js";
import { exportEtcdSnapshot } from "../storage/export.js";
import { importEtcdConfiguration, importEtcdSnapshot } from "../storage/import.js";
import { EtcdWal, syncDirectory } from "../storage/wal.js";
import { membershipSnapshot } from "../storage/v2-snapshot.js";
import { encodeSnapshot, type RaftConfState } from "./codec.js";
import { decodeLogEntry, encodeLogEntry } from "./log-codec.js";
import type { Configuration, HardState, LogEntry, NodeIdentity, PersistentState, Snapshot } from "./types.js";

const native = nativeBindings();

function confState(config: Configuration): RaftConfState {
  return { voters: config.members.filter((m) => !m.learner).map((m) => m.id),
    learners: config.members.filter((m) => m.learner).map((m) => m.id), votersOutgoing: [], learnersNext: [], autoLeave: false };
}

function atomicFile(directory: string, name: string, data: Buffer, unsafeNoFsync: boolean): void {
  const path = join(directory, name), temp = path + ".tmp";
  const fd = openSync(temp, "w", 0o600);
  try { writeFileSync(fd, data); if (!unsafeNoFsync) fsyncSync(fd); } finally { closeSync(fd); }
  renameSync(temp, path);
  syncDirectory(directory, unsafeNoFsync);
}

function indexFromMeta(value: Buffer | undefined): number {
  if (!value) return 0;
  if (value.length !== 8) throw new Error("Invalid etcd backend index");
  const n = Number(value.readBigUInt64BE());
  if (!Number.isSafeInteger(n)) throw new Error("Etcd backend index exceeds the supported integer range");
  return n;
}

export class RaftStorage {
  readonly commitDuration = new Histogram(Array.from({ length: 14 }, (_, i) => 0.001 * 2 ** i));
  private readonly wal: EtcdWal;
  private readonly snapDirectory: string;
  private readonly dbPath: string;
  private checkpointIndex = 0;
  private backendSize = { total: 0, used: 0 };
  private purgeTimer: NodeJS.Timeout | undefined;
  private pinned: object | undefined;

  constructor(directory: string, private readonly memberIdentity: NodeIdentity,
    private readonly maxSnapshots = 5, private readonly maxWals = 5, walDir?: string,
    private readonly unsafeNoFsync = false, private readonly memoryMlock = false,
    private readonly freelistType: FreelistType = "map") {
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

  private pinBackend(): void {
    if (!this.memoryMlock) return;
    if (this.pinned) { native.releaseFile(this.pinned); this.pinned = undefined; }
    const fd = openSync(this.dbPath, "r");
    try { this.pinned = native.pinFile(fd); } finally { closeSync(fd); }
  }

  private backend(): Snapshot | undefined {
    const marker = this.wal.latestSnapshot.index;
    let data = existsSync(this.dbPath) ? readFileSync(this.dbPath) : undefined;
    const meta = (bytes: Buffer) => new Map(new BoltReader(bytes).bucket("meta").map(({ key, value }) => [key.toString(), value]));
    let metadata = data ? meta(data) : new Map<string, Buffer>();
    let index = indexFromMeta(metadata.get("consistent_index"));
    if (marker > index) {
      const staged = join(this.snapDirectory, BigInt(marker).toString(16).padStart(16, "0") + ".snap.db");
      if (!existsSync(staged)) throw new Error("Etcd snapshot backend is missing");
      data = readFileSync(staged); metadata = meta(data); index = indexFromMeta(metadata.get("consistent_index"));
      if (index !== marker) throw new Error("Etcd snapshot backend index does not match");
      renameSync(staged, this.dbPath); syncDirectory(this.snapDirectory, this.unsafeNoFsync);
    }
    if (data) this.pinBackend();
    if (!data || !index) return undefined;
    this.backendSize = new BoltReader(data).size();
    this.checkpointIndex = index;
    return { index, term: indexFromMeta(metadata.get("term")), configuration: importEtcdConfiguration(data, undefined, index),
      state: importEtcdSnapshot(data) };
  }

  load(): PersistentState {
    const snapshot = this.backend(), marker = this.wal.latestSnapshot.index;
    if (marker && !snapshot) throw new Error("Etcd backend is missing");
    const index = snapshot?.index ?? 0, hard = this.wal.hard;
    if (index > hard.commitIndex) {
      // etcd may persist the backend before a commit-only HardState is flushed.
      hard.commitIndex = index;
      this.wal.save(hard);
    }
    const entries = this.wal.records.filter((entry) => entry.index > index).map((entry) => decodeLogEntry(entry));
    return { hard, entries, ...(snapshot ? { snapshot } : {}) };
  }

  identity(): NodeIdentity { return this.memberIdentity; }
  get fsyncDuration(): Histogram { return this.wal.fsyncDuration; }
  get checkpointed(): number { return this.checkpointIndex; }

  localSecret(): Buffer {
    const path = join(this.snapDirectory, "native-peer-secret");
    if (existsSync(path)) return readFileSync(path);
    const secret = randomBytes(32);
    writeFileSync(path, secret, { mode: 0o600, flag: "wx" });
    return secret;
  }

  hardState(hard: HardState): void { this.wal.save(hard); }

  replace(from: number, entries: readonly LogEntry[], hard: HardState): void {
    this.wal.save(hard, from, entries.map(encodeLogEntry));
  }

  checkpoint(snapshot: Snapshot, compact = false): void {
    if (!snapshot.index || snapshot.index <= this.checkpointIndex) return;
    const started = performance.now();
    try {
      const data = exportEtcdSnapshot(snapshot, compact ? 0 : this.backendSize.total, this.freelistType);
      const size = new BoltReader(data).size();
      atomicFile(this.snapDirectory, "db", data, this.unsafeNoFsync);
      this.pinBackend();
      this.backendSize = size;
      this.checkpointIndex = snapshot.index;
    }
    finally { this.commitDuration.observe((performance.now() - started) / 1000); }
  }

  saveSnapshot(snapshot: Snapshot, hard: HardState, keepSuffix: boolean): void {
    if (!snapshot.index) throw new Error("An etcd Raft snapshot needs a committed index");
    const configuration = confState(snapshot.configuration);
    const index = BigInt(snapshot.index).toString(16).padStart(16, "0");
    const term = BigInt(snapshot.term).toString(16).padStart(16, "0");
    const dbName = index + ".snap.db";
    const data = exportEtcdSnapshot(snapshot, this.backendSize.total, this.freelistType);
    const size = new BoltReader(data).size();
    atomicFile(this.snapDirectory, dbName, data, this.unsafeNoFsync);
    const bytes = encodeSnapshot({ data: membershipSnapshot(snapshot.configuration, snapshot.state.versions?.cluster), index: snapshot.index, term: snapshot.term, configuration });
    const wrapped = Buffer.concat([encodeVarints([[1, BigInt(crc32c(bytes))]]), encodeBytes(2, bytes)]);
    atomicFile(this.snapDirectory, `${term}-${index}.snap`, wrapped, this.unsafeNoFsync);
    this.wal.saveSnapshot({ index: snapshot.index, term: snapshot.term, configuration }, hard, keepSuffix);
    renameSync(join(this.snapDirectory, dbName), this.dbPath);
    syncDirectory(this.snapDirectory, this.unsafeNoFsync);
    this.pinBackend();
    this.backendSize = size;
    this.checkpointIndex = snapshot.index;
    for (const name of readdirSync(this.snapDirectory)) {
      const match = /^([0-9a-f]{16})\.snap\.db$/.exec(name);
      if (match && BigInt("0x" + match[1]!) < BigInt(snapshot.index)) unlinkSync(join(this.snapDirectory, name));
    }
  }

  size(): { total: number; used: number } {
    return { ...this.backendSize };
  }

  defragment(snapshot: Snapshot): void {
    this.checkpointIndex = 0;
    this.checkpoint(snapshot, true);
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

  close(): void {
    if (this.purgeTimer) clearInterval(this.purgeTimer);
    if (this.pinned) { native.releaseFile(this.pinned); this.pinned = undefined; }
    this.wal.close();
  }
}
