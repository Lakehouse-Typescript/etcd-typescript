import { closeSync, fstatSync, fsyncSync, ftruncateSync, mkdirSync, openSync, readSync, readdirSync, renameSync, statSync, unlinkSync, writeSync } from "node:fs";
import { dirname, join } from "node:path";
import { crc32c } from "../core/hash.js";
import { Histogram } from "../core/metrics.js";
import { nativeBindings } from "../core/native.js";
import { decodeConfState, encodeConfState, type RaftConfState, type RaftWireEntry } from "../raft/codec.js";
import { decodeRaftEntry, encodeRaftEntry } from "../raft/codec.js";
import { encodeBytes, encodeVarints, readFields, wireBytes, wireNumber } from "../protocol/wire.js";
import type { HardState, NodeIdentity } from "../raft/types.js";

const native = nativeBindings();
const SEGMENT_SIZE = 64_000_000;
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
        native.lock(stale);
        if (sameFile(stale, path)) unlinkSync(path);
      } finally { closeSync(stale); }
      continue;
    }
    try {
      native.lock(fd);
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
  return encodeVarints([[1, BigInt(hard.term)], [2, BigInt(hard.votedFor ?? "0")], [3, BigInt(hard.commitIndex)]]);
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

// The record framing, rolling CRC and segment names match etcd's WAL.
export class EtcdWal {
  readonly fsyncDuration = new Histogram(Array.from({ length: 14 }, (_, i) => 0.001 * 2 ** i));
  private readonly files: Array<{ fd: number; index: number }> = [];
  private readonly entries = new Map<number, RaftWireEntry>();
  private lastEntryIndex = 0;
  private fd = -1;
  private offset = 0;
  private crc = 0;
  private failed = false;
  private sequence = 0;
  private metadata: Buffer;
  private state: HardState = { term: 0, votedFor: null, commitIndex: 0 };
  private snapshot: WalSnapshot = { index: 0, term: 0 };

  constructor(private readonly directory: string, identity: NodeIdentity, private readonly unsafeNoFsync = false) {
    this.metadata = encodeVarints([[1, BigInt(identity.memberId)], [2, BigInt(identity.clusterId)]]);
    mkdirSync(directory, { recursive: true, mode: 0o700 });
    try {
      const names = readdirSync(directory).filter((name) => NAME.test(name)).sort();
      if (!names.length) {
        this.createSegment(0, { index: 0, term: 0 }, [], this.state, true);
        return;
      }
      let seenMetadata = false;
      for (const [i, name] of names.entries()) {
        const match = NAME.exec(name)!;
        const seq = safe(BigInt("0x" + match[1]!)), start = safe(BigInt("0x" + match[2]!));
        if (i && seq !== this.sequence + 1) throw new Error("WAL segment sequence has a gap");
        this.sequence = seq;
        const fd = openSync(join(directory, name), "r+");
        this.files.push({ fd, index: start });
        try { native.lock(fd); }
        catch (error) { throw new Error("Etcd WAL is locked", { cause: error }); }
        let size = fstatSync(fd).size;
        let offset = 0, hasEntries = false;
        const repair = (): void => {
          if (i !== names.length - 1) throw new Error("Invalid WAL frame");
          repairTail(fd, join(directory, name), offset, this.unsafeNoFsync);
          size = offset;
        };
        while (offset < size) {
          if (size - offset < 8) { repair(); break; }
          const length = readAt(fd, 8, offset).readBigUInt64LE();
          if (length === 0n) break;
          const countValue = length & 0x00ffffffffffffffn, padding = Number(length >> 56n) & 7;
          if (countValue > BigInt(size - offset - 8 - padding)) { repair(); break; }
          const count = Number(countValue);
          if (!count || count > 2_147_483_647) throw new Error("Invalid WAL frame");
          const record = readAt(fd, count + padding, offset + 8);
          let fields: ReturnType<typeof readFields>;
          try { fields = readFields(record.subarray(0, count)); }
          catch (error) {
            if (i === names.length - 1 && tornRecord(record, offset + 8)) { repair(); break; }
            throw error;
          }
          const type = safe(wireNumber(fields, 1)), checksum = safe(wireNumber(fields, 2)), data = wireBytes(fields, 3);
          if (type === 4) {
            if (this.crc && checksum !== this.crc) throw new Error("WAL checksum chain does not match");
            this.crc = checksum;
          } else {
            const crc = crc32c(data, this.crc);
            if (checksum !== crc) {
              if (i === names.length - 1 && tornRecord(record, offset + 8)) { repair(); break; }
              throw new Error("WAL checksum does not match");
            }
            this.crc = crc;
            if (type === 1) {
              const meta = readFields(data);
              if (wireNumber(meta, 1).toString() !== identity.memberId || wireNumber(meta, 2).toString() !== identity.clusterId) {
                throw new Error("Data directory belongs to another etcd member");
              }
              seenMetadata = true;
            } else if (type === 2) {
              const entry = decodeRaftEntry(data);
              this.addEntry(entry);
              hasEntries = true;
            } else if (type === 3) {
              const hard = readFields(data), vote = wireNumber(hard, 2);
              this.state = { term: safe(wireNumber(hard, 1)), votedFor: vote ? vote.toString() : null, commitIndex: safe(wireNumber(hard, 3)) };
            } else if (type === 5) {
              const snap = readFields(data), index = safe(wireNumber(snap, 1)), term = safe(wireNumber(snap, 2));
              if (index >= this.snapshot.index) this.snapshot = { index, term,
                ...(snap.has(3) ? { configuration: decodeConfState(wireBytes(snap, 3)) } : {}) };
              if (index && start === index && !hasEntries) { this.entries.clear(); this.lastEntryIndex = 0; }
              else this.discardThrough(index);
            } else throw new Error("Unknown WAL record type " + type);
          }
          offset += 8 + count + padding;
        }
        if (i === names.length - 1) {
          this.fd = fd; this.offset = offset;
          if (size !== offset) ftruncateSync(fd, offset);
        }
      }
      if (!seenMetadata) throw new Error("WAL metadata is missing");
    } catch (error) { this.close(); throw error; }
  }

  get hard(): HardState { return { ...this.state }; }
  get latestSnapshot(): WalSnapshot { return this.snapshot; }
  get records(): RaftWireEntry[] { return [...this.entries.values()].sort((a, b) => a.index - b.index); }

  private truncateFrom(index: number): void {
    if (index > this.lastEntryIndex) return;
    this.lastEntryIndex = 0;
    for (const key of this.entries.keys()) {
      if (key >= index) this.entries.delete(key);
      else this.lastEntryIndex = Math.max(this.lastEntryIndex, key);
    }
  }

  private discardThrough(index: number): void {
    if (index < this.lastEntryIndex || !this.lastEntryIndex) {
      for (const key of this.entries.keys()) if (key <= index) this.entries.delete(key);
    } else {
      this.entries.clear(); this.lastEntryIndex = 0;
    }
  }

  private addEntry(entry: RaftWireEntry): void {
    this.truncateFrom(entry.index);
    this.entries.set(entry.index, entry);
    this.lastEntryIndex = entry.index;
  }

  private record(type: number, data: Buffer): void {
    if (type !== 4) this.crc = crc32c(data, this.crc);
    const record = Buffer.concat([encodeVarints([[1, BigInt(type)], [2, BigInt(this.crc)]]),
      ...(data.length ? [encodeBytes(3, data)] : [])]);
    const padding = (8 - record.length % 8) % 8, frame = Buffer.alloc(8 + record.length + padding);
    frame.writeBigUInt64LE(BigInt(record.length) | (padding ? BigInt(0x80 | padding) << 56n : 0n));
    record.copy(frame, 8);
    writeAll(this.fd, frame, this.offset);
    this.offset += frame.length;
  }

  private sync(): void {
    if (this.unsafeNoFsync) return;
    const started = performance.now();
    try { fsyncSync(this.fd); }
    finally { this.fsyncDuration.observe((performance.now() - started) / 1000); }
  }

  private createSegment(index: number, snapshot: WalSnapshot | undefined, suffix: RaftWireEntry[], hard: HardState, initial = false): void {
    const sequence = initial ? 0 : this.sequence + 1;
    const path = join(this.directory, `${hex(sequence)}-${hex(index)}.wal`), temp = path + ".tmp";
    const oldFd = this.fd, oldOffset = this.offset, oldCrc = this.crc;
    const fd = openSegmentTemp(temp);
    this.files.push({ fd, index });
    try {
      try { statSync(path); throw new Error("WAL segment already exists"); }
      catch (error) { if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error; }
      this.fd = fd; this.offset = 0;
      this.record(4, Buffer.alloc(0));
      this.record(1, this.metadata);
      if (snapshot) {
        const data = Buffer.concat([snapshot.index ? encodeVarints([[1, BigInt(snapshot.index)], [2, BigInt(snapshot.term)]])
          : Buffer.from([8, 0, 16, 0]), ...(snapshot.configuration ? [encodeBytes(3, encodeConfState(snapshot.configuration))] : [])]);
        this.record(5, data);
      }
      for (const entry of suffix) this.record(2, encodeRaftEntry(entry));
      if (hard.term || hard.commitIndex || hard.votedFor) this.record(3, hardBytes(hard));
      this.sync();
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
  }

  save(hard: HardState, from?: number, entries: RaftWireEntry[] = []): void {
    if (this.failed) throw new Error("WAL is unavailable after a write failure");
    try {
      if (from !== undefined) {
        this.truncateFrom(from);
        for (const entry of entries) { this.record(2, encodeRaftEntry(entry)); this.addEntry(entry); }
      }
      this.record(3, hardBytes(hard));
      this.sync();
      this.state = { ...hard };
      if (this.offset >= SEGMENT_SIZE) {
        const last = this.records.at(-1)?.index ?? this.snapshot.index;
        this.createSegment(last + 1, undefined, [], hard);
      }
    } catch (error) {
      // The file or checksum may have advanced only partly. Further writes require recovery.
      this.failed = true;
      throw error;
    }
  }

  saveSnapshot(snapshot: WalSnapshot, hard: HardState, keepSuffix: boolean): void {
    if (this.failed) throw new Error("WAL is unavailable after a write failure");
    try { this.writeSnapshot(snapshot, hard, keepSuffix); }
    catch (error) { this.failed = true; throw error; }
  }

  private writeSnapshot(snapshot: WalSnapshot, hard: HardState, keepSuffix: boolean): void {
    const suffix = keepSuffix ? this.records.filter((entry) => entry.index > snapshot.index) : [];
    this.createSegment(snapshot.index, snapshot, suffix, hard);
    this.entries.clear();
    this.lastEntryIndex = 0;
    for (const entry of suffix) this.addEntry(entry);
    this.snapshot = snapshot;
    this.state = { ...hard };
    // Retain the segment immediately before the snapshot for recovery.
    const first = this.files.findIndex((file) => file.index >= snapshot.index);
    const release = first < 0 ? this.files.length - 1 : first - 1;
    for (const { fd } of this.files.splice(0, Math.max(0, release))) closeSync(fd);
  }

  purge(maxFiles: number): void {
    if (!maxFiles) return;
    const names = readdirSync(this.directory).filter((name) => NAME.test(name)).sort();
    for (const name of names.slice(0, Math.max(0, names.length - maxFiles))) {
      const path = join(this.directory, name), fd = openSync(path, "r+");
      try {
        try { native.lock(fd); } catch { break; }
        unlinkSync(path);
      } finally { closeSync(fd); }
    }
  }

  close(): void {
    for (const { fd } of this.files.splice(0)) { try { closeSync(fd); } catch { /* Already closed. */ } }
    this.fd = -1;
  }
}
