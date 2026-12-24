import { closeSync, existsSync, fsyncSync, openSync, renameSync, unlinkSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";
import { crc32c } from "../core/hash.js";
import { nativeBindings } from "../core/native.js";
import type { EtcdState } from "../core/state.js";
import type { Configuration } from "../raft/types.js";
import { BoltDb, type BoltChange, type BoltView, type BucketChanges } from "./bolt-db.js";
import { writeBolt, type BoltEntry, type FreelistType } from "./bolt.js";
import { alarmEntries, authEntries, clusterEntries, leaseKey, leaseValue, memberEntries, metaEntries, removedMemberEntries } from "./export.js";
import { BackendContents, decodeConfiguration, decodeState } from "./import.js";
import { syncDirectory } from "./wal.js";

/** The place in the Raft log that a state belongs to. */
export interface Position { index: number; term: number; configuration: Configuration }
export interface BackendOptions { freelistType?: FreelistType; unsafeNoFsync?: boolean; memoryMlock?: boolean }

const BUCKETS = ["alarm", "auth", "authRoles", "authUsers", "cluster", "key", "lease", "members", "members_removed", "meta"];
/** Revisions only grow, so pages of the `key` bucket stay almost full, as in etcd. */
const KEY_FILL = 0.9;
const COPY_BYTES = 1024 * 1024;

export function createFile(path: string, data: Buffer, unsafeNoFsync: boolean): void {
  const temp = path + ".tmp", fd = openSync(temp, "w", 0o600);
  try { writeFileSync(fd, data); if (!unsafeNoFsync) fsyncSync(fd); } finally { closeSync(fd); }
  renameSync(temp, path);
  syncDirectory(dirname(path), unsafeNoFsync);
}

/** Keeps etcd's `db` file in step with the state in memory. Only one of its changing operations may run at a time. */
export class Backend {
  private db: BoltDb;
  /** What the buckets other than `key` and `lease` hold. */
  private written: Map<string, Map<string, Buffer>>;
  private contents: BackendContents | undefined;
  private auth: string | undefined;
  private compaction = "";
  private pinned: { file: object; size: number } | undefined;
  private closed = false;
  /** The Raft index and term of the state in the file. */
  index: number;
  term: number;

  private constructor(private path: string, private readonly options: BackendOptions) {
    const contents = this.contents = new BackendContents();
    this.db = new BoltDb(path, (bucket, entry) => contents.add(bucket, entry), options.freelistType, options.unsafeNoFsync, lockDatabase);
    try {
      this.written = contents.buckets;
      this.index = contents.number("consistent_index") ?? 0;
      this.term = contents.number("term") ?? 0;
      this.pin();
    } catch (error) { this.close(); throw error; }
  }

  static open(path: string, options: BackendOptions = {}): Backend { return new Backend(path, options); }

  static create(path: string, options: BackendOptions = {}): Backend {
    createFile(path, writeBolt(new Map(BUCKETS.map((name) => [name, []]))), options.unsafeNoFsync ?? false);
    return new Backend(path, options);
  }

  /** The members in a file that was just opened. */
  configuration(conf?: Parameters<typeof decodeConfiguration>[1]): Configuration { return decodeConfiguration(this.contents!, conf, this.index); }

  /** Checks the contents of a file that was just opened. The result replaces a state with them. */
  decode(): (state: EtcdState) => void {
    const restore = decodeState(this.contents!);
    return (state) => {
      state.trackChanges();
      restore(state, true);
      this.contents = undefined;
      this.written.delete("lease");
    };
  }

  /** The file was moved while it is open. */
  moved(path: string): void { this.path = path; }

  /** Whether the state has something that the file misses, apart from a new Raft index. */
  stale(state: EtcdState): boolean { return state.mvcc.hasChanges || this.compaction !== compactionKey(state); }

  private collect(state: EtcdState, position: Position): BucketChanges[] {
    const changes: BucketChanges[] = [
      { name: "key", changes: state.mvcc.takeChanges(), fill: KEY_FILL },
      { name: "lease", changes: state.leases.takeChanges().map(({ id, lease }) => ({ key: leaseKey(id), ...(lease ? { value: leaseValue(lease) } : {}) }))
        .sort((a, b) => Buffer.compare(a.key, b.key)) },
    ];
    const add = (name: string, entries: BoltEntry[]) => changes.push({ name, changes: this.difference(name, entries) });
    add("meta", metaEntries(position, state.versions.storage, state.mvcc.compacted, Number(state.mvcc.finishedCompactRevision)));
    add("cluster", clusterEntries(state.versions));
    add("members", memberEntries(position.configuration));
    add("members_removed", removedMemberEntries(position.configuration));
    add("alarm", alarmEntries(state.alarms()));
    const auth = `${state.auth.enabled} ${state.auth.revision}`;
    if (auth !== this.auth) {
      for (const [name, entries] of Object.entries(authEntries(state.auth.snapshot()))) add(name, entries);
      this.auth = auth;
    }
    this.compaction = compactionKey(state);
    return changes;
  }

  private difference(name: string, entries: BoltEntry[]): BoltChange[] {
    const old = this.written.get(name), next = new Map(entries.map(({ key, value }) => [key.toString("latin1"), value])), changes: BoltChange[] = [];
    for (const [id, value] of next) if (!old?.get(id)?.equals(value)) changes.push({ key: Buffer.from(id, "latin1"), value });
    for (const id of old?.keys() ?? []) if (!next.has(id)) changes.push({ key: Buffer.from(id, "latin1") });
    this.written.set(name, next);
    return changes.sort((a, b) => Buffer.compare(a.key, b.key));
  }

  commitSync(state: EtcdState, position: Position): void {
    this.db.commitSync(this.collect(state, position));
    this.saved(position);
  }

  /** Takes the state as it is now, and writes it in the background. */
  async commit(state: EtcdState, position: Position): Promise<void> {
    const { index, term } = position;
    await this.db.commit(this.collect(state, position));
    this.saved({ index, term });
  }

  private saved({ index, term }: Pick<Position, "index" | "term">): void {
    this.index = index;
    this.term = term;
    this.pin();
  }

  get size(): { total: number; used: number } { return this.db.size; }
  view(): BoltView { return this.db.view(); }

  /** Copies all entries to a new file without free pages, one part per step. The last step puts it in place.
   * The result makes that durable. When it fails, the member must stop, because a restart could find the old file. */
  *defragment(): Generator<void, () => void> {
    const temp = this.path + ".tmp", { freelistType, unsafeNoFsync = false } = this.options;
    if (existsSync(temp)) unlinkSync(temp);
    writeFileSync(temp, writeBolt(new Map()), { mode: 0o600 });
    const target = new BoltDb(temp, () => {}, freelistType, true, lockDatabase);
    try {
      for (const name of this.db.bucketNames()) {
        let changes: BoltEntry[] = [], bytes = 0;
        const write = () => { target.commitSync([{ name, changes, fill: KEY_FILL }]); changes = []; bytes = 0; };
        for (const entries of this.db.bucket(name)) {
          for (const entry of entries) { changes.push(entry); bytes += entry.key.length + entry.value.length + 16; }
          if (bytes < COPY_BYTES) continue;
          write();
          yield;
          this.checkOpen();
        }
        write();
      }
      target.finishCopy(unsafeNoFsync);
      renameSync(temp, this.path);
    } catch (error) { target.close(); unlinkSync(temp); throw error; }
    const old = this.db;
    this.db = target;
    return () => {
      old.close();
      this.unpin();
      this.pin();
      syncDirectory(dirname(this.path), unsafeNoFsync);
    };
  }

  /** etcd's hash of the whole backend, without the parts that differ between members. */
  *hash(): Generator<void, number> {
    let hash = 0;
    for (const name of this.db.bucketNames()) {
      hash = crc32c(Buffer.from(name), hash);
      for (const entries of this.db.bucket(name)) {
        for (const { key, value } of entries) {
          if (name === "meta" && ["consistent_index", "term", "storageVersion"].includes(key.toString())) continue;
          hash = crc32c(value, crc32c(key, hash));
        }
        yield;
        this.checkOpen();
      }
    }
    return hash;
  }

  /** Keeps the file in memory. The file only grows, so an existing mapping stays right until then. */
  private pin(): void {
    const { total } = this.db.size;
    if (!this.options.memoryMlock || this.pinned && this.pinned.size === total) return;
    this.unpin();
    const fd = openSync(this.path, "r");
    try { this.pinned = { file: nativeBindings().pinFile(fd), size: total }; } finally { closeSync(fd); }
  }

  private unpin(): void {
    if (this.pinned) { nativeBindings().releaseFile(this.pinned.file); this.pinned = undefined; }
  }

  private checkOpen(): void { if (this.closed) throw new Error("The backend was closed"); }

  close(): void {
    this.closed = true;
    this.unpin();
    this.db.close();
  }
}

function lockDatabase(fd: number): void {
  try { nativeBindings().lockDatabase(fd); }
  catch (cause) { throw new Error("Another process uses the Bolt database", { cause }); }
}

function compactionKey({ mvcc }: EtcdState): string { return `${mvcc.compacted} ${mvcc.finishedCompactRevision}`; }
