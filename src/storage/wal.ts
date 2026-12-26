import { closeSync, fdatasync, fstatSync, fsyncSync, ftruncateSync, mkdirSync, openSync, readSync, readdirSync, renameSync, statSync, unlinkSync, write, writeSync } from "node:fs";
import { dirname, join } from "node:path";
import { EtcdServerError } from "../core/errors.js";
import { crc32c } from "../core/hash.js";
import { Histogram } from "../core/metrics.js";
import { nativeBindings } from "../core/native.js";
import { decodeConfState, encodeConfState, type RaftConfState, type RaftWireEntry } from "../raft/codec.js";
import { decodeRaftEntry } from "../raft/codec.js";
import { WireReader, bytesFieldSize, encodeBytes, encodeVarints, readFields, varintSize, wireBytes, wireNumber, writeBytesField, writeVarint } from "../protocol/wire.js";
import type { HardState, NodeIdentity } from "../raft/types.js";

const SEGMENT_SIZE = 64_000_000;
/** Writing this much to the page cache takes less time than handing the write to another thread. */
const DIRECT_WRITE = 64 * 1024;
const CRC = 4, METADATA = 1, ENTRY = 2, STATE = 3, SNAPSHOT = 5;
const EMPTY = Buffer.alloc(0);
const NAME = /^([0-9a-f]{16})-([0-9a-f]{16})\.wal$/;
const hex = (n: number): string => BigInt(n).toString(16).padStart(16, "0");
const safe = (n: bigint): number => {
  const value = Number(n);
  if (!Number.isSafeInteger(value)) throw new Error("WAL index exceeds the supported integer range");
  return value;
};

function sameFile(fd: number, path: string): boolean {
  const opened = fstatSync(fd);
  try {
    const current = statSync(path);
    return opened.dev === current.dev && opened.ino === current.ino;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return false;
    throw error;
  }
}

function openSegmentTemp(path: string): number {
  for (let attempt = 0; attempt < 3; attempt++) {
    let fd: number;
    try { fd = openSync(path, "wx+", 0o600); }
    catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
      let stale: number;
      try { stale = openSync(path, "r+"); }
      catch (error) {
        if ((error as NodeJS.ErrnoException).code === "ENOENT") continue;
        throw error;
      }
      try {
        nativeBindings().lock(stale);
        if (sameFile(stale, path)) unlinkSync(path);
      } finally { closeSync(stale); }
      continue;
    }
    try {
      nativeBindings().lock(fd);
      if (!sameFile(fd, path)) throw new Error("WAL segment creation was interrupted");
      return fd;
    } catch (error) { closeSync(fd); throw error; }
  }
  throw new Error("Cannot create WAL segment");
}

export function syncDirectory(path: string, unsafeNoFsync = false): void {
  if (unsafeNoFsync) return;
  const fd = openSync(path, "r");
  try { fsyncSync(fd); } finally { closeSync(fd); }
}

export function writeAll(fd: number, data: Buffer, offset: number): void {
  let written = 0;
  while (written < data.length) {
    const n = writeSync(fd, data, written, data.length - written, offset + written);
    if (!n) throw new Error("WAL write failed");
    written += n;
  }
}

function readAt(fd: number, length: number, offset: number): Buffer {
  const data = Buffer.alloc(length);
  let read = 0;
  while (read < length) {
    const n = readSync(fd, data, read, length - read, offset + read);
    if (!n) throw new Error("Incomplete WAL record");
    read += n;
  }
  return data;
}

// The little-endian length is outside the rolling CRC. A complete protobuf
// data header gives us a second length, even when the payload was cut short.
// Inspect only the prefix so a damaged length cannot force a large allocation.
function declaredRecordSize(prefix: Buffer): number | undefined {
  const reader = new WireReader(prefix);
  try {
    while (reader.next()) {
      if (reader.field === 3 && reader.type === 2) {
        const length = reader.number();
        return reader.offset + length;
      }
      if (reader.type !== 0 || (reader.field !== 1 && reader.field !== 2)) return;
      reader.number();
    }
  } catch {
    // A cut through the header itself may leave an incomplete varint.
  }
  return;
}

// etcd treats a zeroed sector in the final record as a torn write.
function tornRecord(data: Buffer, offset: number): boolean {
  let start = 0;
  while (start < data.length) {
    const end = Math.min(data.length, start + 512 - ((offset + start) % 512));
    if (data.subarray(start, end).every((byte) => byte === 0)) return true;
    start = end;
  }
  return false;
}

function repairTail(fd: number, path: string, offset: number, unsafeNoFsync: boolean): void {
  const backupFd = openSync(path + ".broken", "w", 0o600);
  try {
    const size = fstatSync(fd).size;
    for (let position = 0; position < size; position += 1024 * 1024) {
      writeAll(backupFd, readAt(fd, Math.min(1024 * 1024, size - position), position), position);
    }
    if (!unsafeNoFsync) fsyncSync(backupFd);
  } finally { closeSync(backupFd); }
  syncDirectory(dirname(path), unsafeNoFsync);
  ftruncateSync(fd, offset);
  if (!unsafeNoFsync) fsyncSync(fd);
}

function hardBytes(hard: HardState): Buffer {
  return encodeVarints([[1, hard.term], [2, BigInt(hard.votedFor ?? "0")], [3, hard.commitIndex]]);
}

function snapshotBytes(snapshot: WalSnapshot): Buffer {
  return Buffer.concat([snapshot.index ? encodeVarints([[1, snapshot.index], [2, snapshot.term]]) : Buffer.from([8, 0, 16, 0]),
    ...(snapshot.configuration ? [encodeBytes(3, encodeConfState(snapshot.configuration))] : [])]);
}

/** The part of a Raft entry before its data. */
function entryHead(entry: RaftWireEntry): Buffer {
  const head = encodeVarints([[1, entry.type], [2, entry.term], [3, entry.index]]), { length } = entry.data;
  if (!length) return head;
  const size = Buffer.allocUnsafe(1 + varintSize(length));
  size[0] = 34;
  writeVarint(size, 1, length);
  return Buffer.concat([head, size]);
}

export interface WalSnapshot { index: number; term: number; configuration?: RaftConfState }

export function storedWalIdentity(directory: string): Pick<NodeIdentity, "memberId" | "clusterId"> | undefined {
  try {
    const name = readdirSync(directory).filter((entry) => NAME.test(entry)).sort()[0];
    if (!name) return undefined;
    const fd = openSync(join(directory, name), "r");
    try {
      let offset = 0;
      for (let i = 0; i < 4; i++) {
        const frame = readAt(fd, 8, offset).readBigUInt64LE();
        const size = safe(frame & 0x00ffffffffffffffn), padding = Number(frame >> 56n) & 7;
        if (!size || size > 1024 * 1024) throw new Error("Invalid WAL metadata frame");
        const record = readFields(readAt(fd, size, offset + 8));
        if (wireNumber(record, 1) === 1n) {
          const meta = readFields(wireBytes(record, 3));
          const memberId = wireNumber(meta, 1), clusterId = wireNumber(meta, 2);
          if (!memberId || !clusterId) throw new Error("Invalid WAL identity");
          return { memberId: memberId.toString(), clusterId: clusterId.toString() };
        }
        offset += 8 + size + padding;
      }
      throw new Error("WAL metadata is missing");
    } finally { closeSync(fd); }
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return undefined;
    throw error;
  }
}

type Pending = { entry: RaftWireEntry; snapshot?: undefined } | { entry?: undefined; snapshot: WalSnapshot };

/**
 * The record framing, rolling CRC and segment names match etcd's WAL. `append()` collects records, and one `flush()`
 * then writes all of them and waits once for the disk. `save()` does both at once.
 */
export class EtcdWal {
  readonly fsyncDuration = new Histogram(Array.from({ length: 14 }, (_, i) => 0.001 * 2 ** i));
  private readonly files: Array<{ fd: number; index: number }> = [];
  /** The entries after the last snapshot, without gaps. */
  private log: RaftWireEntry[] = [];
  private fd = -1;
  private offset = 0;
  /** The file that has its full size. */
  private reserved = -1;
  private crc = 0;
  private failed = false;
  private sequence = 0;
  private readonly metadata: Buffer;
  private state: HardState = { term: 0, votedFor: null, commitIndex: 0 };
  private snapshot: WalSnapshot = { index: 0, term: 0 };
  private pending: Pending[] = [];
  private stateChanged = false;
  /** Whether something waits that a member must not confirm before it is on the disk. A new commit index is not. */
  private unsynced = false;
  private durable = 0;
  private flight: { fd: number; data: Buffer; offset: number; index: number } | undefined;
  /** The last snapshot on the disk, and the last one whose older segments were released. */
  private releasable = 0;
  private released = 0;
  private closing = false;
  private readonly closed: Array<() => void> = [];

  constructor(private readonly directory: string, identity: NodeIdentity, private readonly unsafeNoFsync = false) {
    this.metadata = encodeVarints([[1, BigInt(identity.memberId)], [2, BigInt(identity.clusterId)]]);
    mkdirSync(directory, { recursive: true, mode: 0o700 });
    try {
      const names = readdirSync(directory).filter((name) => NAME.test(name)).sort();
      if (!names.length) { this.createSegment(0, { index: 0, term: 0 }, [], this.state, true); return; }
      let seenMetadata = false;
      for (const [i, name] of names.entries()) seenMetadata = this.readSegment(name, i, i === names.length - 1, identity) || seenMetadata;
      if (!seenMetadata) throw new Error("WAL metadata is missing");
      this.durable = this.lastIndex;
    } catch (error) { this.close(); throw error; }
  }

  /** Reads one segment, and returns whether it names the member. A record that was cut off at the end is removed. */
  private readSegment(name: string, position: number, last: boolean, identity: NodeIdentity): boolean {
    const match = NAME.exec(name)!, path = join(this.directory, name);
    const seq = safe(BigInt("0x" + match[1]!)), start = safe(BigInt("0x" + match[2]!));
    if (position && seq !== this.sequence + 1) throw new Error("WAL segment sequence has a gap");
    this.sequence = seq;
    const fd = openSync(path, "r+");
    this.files.push({ fd, index: start });
    try { nativeBindings().lock(fd); }
    catch (cause) { throw new EtcdServerError("DATA_DIR_IN_USE", "Another member is using the data in " + this.directory, { cause }); }
    let offset = 0, end = fstatSync(fd).size, hasEntries = false, seenMetadata = false;
    // Segments reserve space beyond the last frame. Read ahead only as we replay.
    let window: Buffer = EMPTY, startOffset = 0;
    const bytes = (position: number, length: number): Buffer => {
      if (position + length > startOffset + window.length) {
        startOffset = position;
        window = readAt(fd, Math.min(end - position, Math.max(256 * 1024, length)), position);
      }
      return window.subarray(position - startOffset, position - startOffset + length);
    };
    const repair = (): void => {
      if (!last) throw new Error("Invalid WAL frame");
      repairTail(fd, path, offset, this.unsafeNoFsync);
      end = offset;
    };
    while (offset < end) {
      if (end - offset < 8) { repair(); break; }
      const frame = bytes(offset, 8).readBigUInt64LE();
      if (frame === 0n) {
        // Only the unused space at the end of a preallocated segment is zero.
        const zeros = Buffer.alloc(256 * 1024);
        for (let at = offset + 8; at < end; at += zeros.length) {
          const tail = bytes(at, Math.min(end - at, zeros.length));
          if (!tail.equals(zeros.subarray(0, tail.length))) {
            throw new Error("Invalid WAL frame: data follows a zero length");
          }
        }
        break;
      }
      const countValue = frame & 0x00ffffffffffffffn, padding = Number(frame >> 56n) & 7;
      if (!countValue || countValue > 2_147_483_647n) {
        throw new Error("Invalid WAL frame length");
      }
      if (countValue > BigInt(end - offset - 8 - padding)) {
        const size = declaredRecordSize(bytes(offset + 8, Math.min(32, end - offset - 8)));
        if (size !== undefined && size !== Number(countValue)) throw new Error("Invalid WAL frame length");
        repair();
        break;
      }
      const count = Number(countValue);
      const record = bytes(offset + 8, count + padding);
      const torn = () => {
        if (!last || !tornRecord(record, offset + 8)) return false;
        const size = declaredRecordSize(record.subarray(0, count));
        if (size !== undefined && size !== count) throw new Error("Invalid WAL frame length");
        return true;
      };
      let fields: ReturnType<typeof readFields>;
      try { fields = readFields(record.subarray(0, count)); }
      catch (error) { if (torn()) { repair(); break; } throw error; }
      const type = safe(wireNumber(fields, 1)), checksum = safe(wireNumber(fields, 2)), data = wireBytes(fields, 3);
      if (type === CRC) {
        if (this.crc && checksum !== this.crc) throw new Error("WAL checksum chain does not match");
        this.crc = checksum;
      } else {
        const crc = crc32c(data, this.crc);
        if (checksum !== crc) {
          if (torn()) { repair(); break; }
          throw new Error("WAL checksum does not match");
        }
        this.crc = crc;
        if (type === METADATA) {
          const meta = readFields(data);
          if (wireNumber(meta, 1).toString() !== identity.memberId || wireNumber(meta, 2).toString() !== identity.clusterId) {
            throw new Error("Data directory belongs to another etcd member");
          }
          seenMetadata = true;
        } else if (type === ENTRY) {
          const entry = decodeRaftEntry(data);
          // A copy, so that small entries do not retain the read window.
          entry.data = Buffer.from(entry.data);
          this.addEntry(entry);
          hasEntries = true;
        } else if (type === STATE) {
          const hard = readFields(data), vote = wireNumber(hard, 2);
          this.state = { term: safe(wireNumber(hard, 1)), votedFor: vote ? vote.toString() : null, commitIndex: safe(wireNumber(hard, 3)) };
        } else if (type === SNAPSHOT) {
          const snap = readFields(data), index = safe(wireNumber(snap, 1)), term = safe(wireNumber(snap, 2));
          if (index >= this.snapshot.index) this.snapshot = { index, term,
            ...(snap.has(3) ? { configuration: decodeConfState(wireBytes(snap, 3)) } : {}) };
          if (index && start === index && !hasEntries) this.log = [];
          else this.discardThrough(index);
        } else throw new Error("Unknown WAL record type " + type);
      }
      offset += 8 + count + padding;
    }
    if (last) {
      this.fd = fd; this.offset = offset;
      if (end !== offset) ftruncateSync(fd, offset);
    }
    return seenMetadata;
  }

  get hard(): HardState { return { ...this.state }; }
  get latestSnapshot(): WalSnapshot { return this.snapshot; }
  get records(): RaftWireEntry[] { return [...this.log]; }
  /** The last entry that is on the disk, together with all entries before it. */
  get durableIndex(): number { return this.durable; }
  /** Whether a member has to wait for `flush()` before it answers. */
  get mustSync(): boolean { return this.unsynced; }
  get flushing(): boolean { return this.flight !== undefined; }
  private get lastIndex(): number { return this.log.at(-1)?.index ?? this.snapshot.index; }

  private truncateFrom(index: number): void {
    const first = this.log[0]?.index;
    if (first !== undefined && index - first < this.log.length) this.log.length = Math.max(0, index - first);
    this.durable = Math.min(this.durable, index - 1);
    if (this.flight) this.flight.index = Math.min(this.flight.index, index - 1);
  }

  private discardThrough(index: number): void {
    const first = this.log[0]?.index;
    if (first !== undefined && first <= index) this.log = this.log.slice(index - first + 1);
  }

  private addEntry(entry: RaftWireEntry): void {
    this.truncateFrom(entry.index);
    if (this.log.length && entry.index !== this.log.at(-1)!.index + 1) this.log = [];
    this.log.push(entry);
  }

  /** The bytes of a record, which continue the checksum of the records before it. */
  private record(type: number, head: Buffer, body: Buffer = EMPTY): Buffer {
    if (type !== CRC) this.crc = crc32c(body, crc32c(head, this.crc));
    const length = head.length + body.length;
    const size = 1 + varintSize(type) + (this.crc ? 1 + varintSize(this.crc) : 0) + (length ? bytesFieldSize(3, length) : 0);
    const padding = (8 - size % 8) % 8, frame = Buffer.allocUnsafe(8 + size + padding);
    frame.writeUInt32LE(size, 0);
    frame.writeUInt32LE((padding ? (0x80 | padding) << 24 : 0) >>> 0, 4);
    let offset = 8;
    frame[offset++] = 8;
    offset = writeVarint(frame, offset, type);
    if (this.crc) { frame[offset++] = 16; offset = writeVarint(frame, offset, this.crc); }
    if (length) {
      offset = writeBytesField(frame, offset, 3, head, length);
      body.copy(frame, offset);
    }
    frame.fill(0, 8 + size);
    return frame;
  }

  private write(...records: Buffer[]): void {
    const data = records.length === 1 ? records[0]! : Buffer.concat(records);
    writeAll(this.fd, data, this.offset);
    this.offset += data.length;
  }

  private syncNow(): void {
    if (this.unsafeNoFsync) return;
    const started = performance.now();
    try { fsyncSync(this.fd); }
    finally { this.fsyncDuration.observe((performance.now() - started) / 1000); }
  }

  /**
   * Gives the current segment its full size, so that later writes do not change the size of the file. The disk then needs about
   * half the time to synchronize a small write. The unused end reads as zeros and takes no space on most file systems.
   * After a start this waits for the first write, so that opening a log does not change it.
   */
  private reserve(): void {
    if (this.reserved === this.fd) return;
    this.reserved = this.fd;
    if (this.unsafeNoFsync || this.offset >= SEGMENT_SIZE) return;
    // Shortening it first removes what an interrupted write may have left behind the last record.
    ftruncateSync(this.fd, this.offset);
    ftruncateSync(this.fd, SEGMENT_SIZE);
  }

  private createSegment(index: number, snapshot: WalSnapshot | undefined, suffix: readonly RaftWireEntry[], hard: HardState, initial = false): void {
    const sequence = initial ? 0 : this.sequence + 1;
    const path = join(this.directory, `${hex(sequence)}-${hex(index)}.wal`), temp = path + ".tmp";
    const oldFd = this.fd, oldOffset = this.offset, oldCrc = this.crc;
    const fd = openSegmentTemp(temp);
    this.files.push({ fd, index });
    try {
      try { statSync(path); throw new Error("WAL segment already exists"); }
      catch (error) { if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error; }
      this.fd = fd; this.offset = 0;
      this.write(this.record(CRC, EMPTY), this.record(METADATA, this.metadata),
        ...(snapshot ? [this.record(SNAPSHOT, snapshotBytes(snapshot))] : []),
        ...suffix.map((entry) => this.record(ENTRY, entryHead(entry), entry.data)),
        ...(hard.term || hard.commitIndex || hard.votedFor ? [this.record(STATE, hardBytes(hard))] : []));
      this.reserve();
      this.syncNow();
      renameSync(temp, path);
      syncDirectory(this.directory, this.unsafeNoFsync);
      this.sequence = sequence;
    } catch (error) {
      this.fd = oldFd; this.offset = oldOffset; this.crc = oldCrc;
      this.files.pop();
      try { if (sameFile(fd, temp)) unlinkSync(temp); } catch { /* Recovery can remove a leftover temporary file. */ }
      closeSync(fd);
      throw error;
    }
    if (oldFd >= 0) this.trim(oldFd, oldOffset);
  }

  /** Removes the reserved space of a file that gets no more records. The file is valid with that space too. */
  private trim(fd: number, offset: number): void {
    try { ftruncateSync(fd, offset); } catch { /* The end reads as zeros, which recovery skips. */ }
  }

  private check(): void { if (this.failed) throw new Error("WAL is unavailable after a write failure"); }

  /** Collects a change of the log. Entries from `from` on replace those that are there. */
  append(hard: HardState, from?: number, entries: readonly RaftWireEntry[] = []): void {
    this.check();
    if (from !== undefined) {
      this.truncateFrom(from);
      for (const entry of entries) { this.addEntry(entry); this.pending.push({ entry }); }
      if (entries.length) this.unsynced = true;
    }
    const { term, votedFor, commitIndex } = this.state;
    if (hard.term !== term || hard.votedFor !== votedFor) this.unsynced = true;
    else if (hard.commitIndex === commitIndex) return;
    this.state = { ...hard };
    this.stateChanged = true;
  }

  /** Collects the note that the backend has all entries up to this one. Older segments are no longer needed after it. */
  appendSnapshot(snapshot: WalSnapshot): void {
    this.check();
    this.pending.push({ snapshot });
    this.snapshot = snapshot;
    this.discardThrough(snapshot.index);
    this.unsynced = true;
  }

  /**
   * Writes a new commit index at once if nothing else waits for the disk. It needs no fsync: without it a restart only
   * commits the entries again. `--force-new-cluster` however drops the entries after it, also when just the process ended.
   */
  writeCommitIndex(): void {
    if (this.failed || this.closing || this.flight || this.unsynced || this.pending.length || !this.stateChanged || this.offset >= SEGMENT_SIZE) return;
    this.attempt(() => this.write(this.take()));
  }

  private take(): Buffer {
    const records = this.pending.map(({ entry, snapshot }) => entry ? this.record(ENTRY, entryHead(entry), entry.data)
      : this.record(SNAPSHOT, snapshotBytes(snapshot)));
    if (this.stateChanged) records.push(this.record(STATE, hardBytes(this.state)));
    this.pending = [];
    this.stateChanged = false;
    this.unsynced = false;
    return records.length === 1 ? records[0]! : Buffer.concat(records);
  }

  private attempt<T>(operation: () => T): T {
    this.check();
    // The file or checksum may have advanced only partly after a failure. Further writes require recovery.
    try { return operation(); } catch (error) { this.failed = true; throw error; }
  }

  /** Starts a new segment when the current one is full. What still waits goes to the new one. */
  private rotate(): void {
    if (this.offset < SEGMENT_SIZE) return;
    let first = this.lastIndex + 1;
    for (const { entry } of this.pending) if (entry && entry.index < first) first = entry.index;
    // The commit index may belong to an entry that is not written yet.
    this.createSegment(first, undefined, [], { ...this.state, commitIndex: Math.min(this.state.commitIndex, this.durable) });
  }

  /** Writes everything that was collected and waits for the disk. */
  flushSync(): void {
    this.attempt(() => {
      const { flight } = this;
      // The other thread may not have finished. Writing the same bytes to the same place again does no harm.
      if (flight) writeAll(flight.fd, flight.data, flight.offset);
      this.reserve();
      this.write(this.take());
      this.syncNow();
      this.durable = this.lastIndex;
      this.releasable = this.snapshot.index;
      if (!flight) this.rotate();
      this.release();
    });
  }

  /** Like `flushSync()`, but other work goes on until the disk has everything. Only one call can run at a time. */
  async flush(): Promise<void> {
    if (this.flight) throw new Error("The WAL is already being written");
    if (!this.pending.length && !this.stateChanged) return;
    const { flight, snapshot } = this.attempt(() => {
      this.rotate();
      this.reserve();
      const data = this.take(), start = this.offset;
      this.offset += data.length;
      if (data.length <= DIRECT_WRITE) writeAll(this.fd, data, start);
      return { flight: this.flight = { fd: this.fd, data, offset: start, index: this.lastIndex }, snapshot: this.snapshot.index };
    });
    try {
      if (flight.data.length > DIRECT_WRITE) await writeLater(flight.fd, flight.data, flight.offset);
      if (!this.unsafeNoFsync) {
        const started = performance.now();
        try { await new Promise<void>((resolve, reject) => { fdatasync(flight.fd, (error) => { if (error) reject(error); else resolve(); }); }); }
        finally { this.fsyncDuration.observe((performance.now() - started) / 1000); }
      }
      this.durable = Math.max(this.durable, flight.index);
      this.releasable = snapshot;
    } catch (error) { this.failed = true; throw error; }
    finally {
      this.flight = undefined;
      if (this.closing) this.closeFiles(); else if (!this.failed) this.release();
    }
    this.writeCommitIndex();
  }

  save(hard: HardState, from?: number, entries: readonly RaftWireEntry[] = []): void {
    this.append(hard, from, entries);
    this.flushSync();
  }

  /** Starts a new segment with a snapshot. Only the entries after it stay, or none of them. */
  saveSnapshot(snapshot: WalSnapshot, hard: HardState, keepSuffix: boolean): void {
    this.flushSync();
    this.attempt(() => {
      const suffix = keepSuffix ? this.log.filter((entry) => entry.index > snapshot.index) : [];
      this.createSegment(snapshot.index, snapshot, suffix, hard);
      this.log = suffix;
      this.snapshot = snapshot;
      this.state = { ...hard };
      this.durable = this.lastIndex;
      this.releasable = this.released = snapshot.index;
      // Retain the segment immediately before the snapshot for recovery.
      const first = this.files.findIndex((file) => file.index >= snapshot.index);
      this.closeSegments(first < 0 ? this.files.length - 1 : first - 1);
    });
  }

  /** Lets `purge()` remove the segments that only have entries of the last snapshot. */
  private release(): void {
    if (this.releasable <= this.released) return;
    let keep = this.files.length - 1;
    while (keep > 0 && this.files[keep]!.index > this.releasable) keep--;
    this.closeSegments(keep);
    this.released = this.releasable;
  }

  private closeSegments(count: number): void {
    if (count <= 0) return;
    const busy = this.flight?.fd, files = this.files.splice(0, count);
    for (const file of files) if (file.fd === busy) this.files.unshift(file); else closeSync(file.fd);
  }

  purge(maxFiles: number): void {
    if (!maxFiles) return;
    const names = readdirSync(this.directory).filter((name) => NAME.test(name)).sort();
    for (const name of names.slice(0, Math.max(0, names.length - maxFiles))) {
      const path = join(this.directory, name), fd = openSync(path, "r+");
      try {
        try { nativeBindings().lock(fd); } catch { break; }
        unlinkSync(path);
      } finally { closeSync(fd); }
    }
  }

  private closeFiles(): void {
    if (this.fd >= 0 && !this.failed) this.trim(this.fd, this.offset);
    for (const { fd } of this.files.splice(0)) { try { closeSync(fd); } catch { /* Already closed. */ } }
    this.fd = -1;
    for (const done of this.closed.splice(0)) done();
  }

  /** Writes what is left and closes the files, at once unless another thread still uses them. */
  close(): Promise<void> {
    if (!this.closing) {
      this.closing = true;
      try { if (this.fd >= 0 && !this.failed && (this.pending.length || this.stateChanged)) this.flushSync(); }
      finally { if (!this.flight) this.closeFiles(); }
    }
    return this.flight ? new Promise((resolve) => this.closed.push(resolve)) : Promise.resolve();
  }
}

async function writeLater(fd: number, data: Buffer, offset: number): Promise<void> {
  let written = 0;
  while (written < data.length) {
    const count = await new Promise<number>((resolve, reject) => {
      write(fd, data, written, data.length - written, offset + written, (error, n) => { if (error) reject(error); else resolve(n); });
    });
    if (!count) throw new Error("WAL write failed");
    written += count;
  }
}
