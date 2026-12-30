import { setImmediate as nextTurn, setTimeout as sleep } from "node:timers/promises";
import { encodeKeyValue, encodeTombstone, keyValueSize, revisionKey, writeKeyValue } from "../protocol/kv-codec.js";
import { inRange, int64, int64Text } from "./bytes.js";
import { errors, EtcdServerError } from "./errors.js";
import { crc32c } from "./hash.js";
import { KeyIndex, keyId, visibleAt, type KeyItem, type Version } from "./key-index.js";
import type {
  Compare, DeleteRequest, DeleteResponse, Header, Int64, KeyValue, PutRequest, PutResponse,
  RangeRequest, RangeResponse, RequestOp, ResponseOp, TxnRequest, TxnResponse, WatchEvent,
} from "./messages.js";

interface Interval { key: Uint8Array; end?: Uint8Array }
interface Writes { puts: Map<string, Uint8Array>; deletes: Interval[] }
interface PlannedTxn { succeeded: boolean; operations: PlannedOp[] }
type PlannedOp =
  | { kind: "range"; request: RangeRequest }
  | { kind: "put"; request: PutRequest }
  | { kind: "delete"; request: DeleteRequest }
  | { kind: "txn"; plan: PlannedTxn };

/** One version of a key, as snapshots and `history()` show it. */
export interface StoredVersion { kv: KeyValue; deleted: boolean; sub: number }
export interface MvccSnapshot {
  revision: string;
  compactRevision: string;
  entries: Array<[string, StoredVersion[]]>;
  events: Array<[string, WatchEvent[]]>;
}
export interface HashResult { hash: number; compact_revision: string; hash_revision: string }
/** One compaction. `resumed` means that a restart interrupted it. */
interface Compaction { revision: number; previous: number; resumed: boolean }
export interface CompactionOptions { batchLimit?: number; sleepMs?: number }
/** A change of the `key` bucket in the backend file, where the keys are revisions. */
export interface RevisionChange { key: Buffer; value?: Buffer }

const EMPTY = Buffer.alloc(0);
const NO_KEY: KeyValue = { key: EMPTY, value: EMPTY, create_revision: "0", mod_revision: "0", version: "0", lease: "0" };
const SLICE_MS = 5;

function versionSize(kv: KeyValue): number { return kv.key.length + kv.value.length + 64; }

/** Whether a compaction at `revision` keeps this version: the newest one of each key, and a deletion at exactly this revision. */
function survives(version: Version, revision: number): boolean {
  return version.main > revision || version.until > revision && (!version.deleted || version.main === revision);
}

function safeRevision(value: string): number {
  const revision = Number(int64(value));
  if (!Number.isSafeInteger(revision)) throw new Error("Revision exceeds the supported integer range");
  return revision;
}
/** A revision in a request. Values that a number cannot hold are far above every stored revision and stay so. */
function requestRevision(value: Int64 | undefined): number { return value === undefined || value === "0" ? 0 : Number(int64(value)); }

function toEvent({ kv, deleted, previous }: Version): WatchEvent {
  return { type: deleted ? "DELETE" : "PUT", kv, ...(previous === undefined ? {} : { prev_kv: previous }) };
}
function tombstone(key: Buffer, revision: number): KeyValue {
  return { key, value: EMPTY, create_revision: "0", mod_revision: int64Text(revision), version: "0", lease: "0" };
}

function header(revision: number): Header { return { revision: `${revision}` as `${bigint}` }; }
function requireKey(key: Uint8Array | undefined): asserts key is Uint8Array {
  if (!key?.length) throw errors.emptyKey();
}

const SORT_ORDERS = ["NONE", "ASCEND", "DESCEND"], SORT_TARGETS = ["KEY", "VERSION", "CREATE", "MOD", "VALUE"];
const COMPARE_TARGETS = ["VERSION", "CREATE", "MOD", "VALUE", "LEASE"], COMPARE_RESULTS = ["EQUAL", "GREATER", "LESS", "NOT_EQUAL"];

function enumValue(value: string | number | undefined, names: readonly string[]): string {
  if (value === undefined) return names[0]!;
  const name = typeof value === "number" ? names[value] : value;
  if (name === undefined || !names.includes(name)) throw errors.invalid("invalid enum value");
  return name;
}

export function validateRange(request: RangeRequest): void {
  requireKey(request.key);
  try {
    enumValue(request.sort_order, SORT_ORDERS);
    enumValue(request.sort_target, SORT_TARGETS);
  } catch { throw errors.invalid("invalid sort option"); }
  for (const n of [request.limit, request.revision, request.min_mod_revision, request.max_mod_revision,
    request.min_create_revision, request.max_create_revision]) if (n !== undefined && n !== "0") int64(n);
}

export function validatePut(request: PutRequest): void {
  requireKey(request.key);
  if (request.ignore_value && request.value?.length) throw errors.invalid("value is provided");
  if (request.ignore_lease && int64(request.lease) !== 0n) throw errors.invalid("lease is provided");
  int64(request.lease);
}

function addPut(writes: Writes, key: Uint8Array): void {
  const id = keyId(key);
  if (writes.puts.has(id) || writes.deletes.some((d) => inRange(key, d.key, d.end))) {
    throw errors.duplicateKey();
  }
  writes.puts.set(id, key);
}

type TxnSource = "request" | "committed";

export function validateTxn(request: TxnRequest, budget = Infinity, source: TxnSource = "request"): void {
  // etcd checks every operation before looking for overlapping writes. Each pass descends the tree once.
  validateOperations(request, budget);
  validateWrites(request.success ?? [], source);
  validateWrites(request.failure ?? [], source);
}

function validateOperations(request: TxnRequest, budget: number): void {
  const compares = request.compare ?? [], success = request.success ?? [], failure = request.failure ?? [];
  const size = Math.max(compares.length, success.length, failure.length);
  if (size > budget) throw errors.invalid("too many operations in txn request");
  for (const cmp of compares) {
    requireKey(cmp.key);
    enumValue(cmp.target, COMPARE_TARGETS);
    enumValue(cmp.result, COMPARE_RESULTS);
  }
  for (const op of [...success, ...failure]) {
    const count = [op.request_range, op.request_put, op.request_delete_range, op.request_txn]
      .filter((part) => part !== undefined).length;
    if (count !== 1) throw errors.keyNotFound();
    if (op.request_range) validateRange(op.request_range);
    if (op.request_put) validatePut(op.request_put);
    if (op.request_delete_range) requireKey(op.request_delete_range.key);
    if (op.request_txn) validateOperations(op.request_txn, budget - size);
  }
}

function validateWrites(operations: RequestOp[], source: TxnSource): Writes {
  const writes: Writes = { puts: new Map(), deletes: [] };
  for (const op of operations) {
    if (op.request_delete_range) {
      const d = op.request_delete_range;
      writes.deletes.push({ key: d.key, ...(d.range_end === undefined ? {} : { end: d.range_end }) });
    }
  }
  for (const op of operations) {
    if (!op.request_txn) continue;
    const a = validateWrites(op.request_txn.success ?? [], source);
    const b = validateWrites(op.request_txn.failure ?? [], source);
    // Check earlier siblings before merging this child's mutually exclusive branches.
    // Older members could commit a put followed by a sibling delete. Preserve their log on replay.
    if (source === "request" && (a.deletes.length || b.deletes.length)) {
      for (const key of writes.puts.values()) {
        if (a.deletes.some((d) => inRange(key, d.key, d.end)) || b.deletes.some((d) => inRange(key, d.key, d.end))) {
          throw errors.duplicateKey();
        }
      }
    }
    for (const key of a.puts.values()) addPut(writes, key);
    for (const [id, key] of b.puts) if (!a.puts.has(id)) addPut(writes, key);
    writes.deletes.push(...a.deletes, ...b.deletes);
  }
  for (const op of operations) if (op.request_put) addPut(writes, op.request_put.key);
  return writes;
}

/** The one-byte zero end denotes all remaining keys. */
function rangeEndId(end: Uint8Array): string | undefined {
  return end.length === 1 && end[0] === 0 ? undefined : keyId(end);
}

function compareNumbers(a: bigint, b: bigint): number { return a < b ? -1 : a > b ? 1 : 0; }

function compareKv(cmp: Compare, kv: KeyValue | undefined): boolean {
  const target = enumValue(cmp.target, COMPARE_TARGETS);
  let result: number;
  if (target === "VALUE") {
    if (!kv) return false;
    result = Buffer.compare(kv.value, cmp.value ?? Buffer.alloc(0));
  } else {
    const a = target === "VERSION" ? kv?.version : target === "CREATE" ? kv?.create_revision :
      target === "MOD" ? kv?.mod_revision : kv?.lease;
    const b = target === "VERSION" ? cmp.version : target === "CREATE" ? cmp.create_revision :
      target === "MOD" ? cmp.mod_revision : cmp.lease;
    result = compareNumbers(int64(a), int64(b));
  }
  switch (enumValue(cmp.result, COMPARE_RESULTS)) {
    case "EQUAL": return result === 0;
    case "GREATER": return result > 0;
    case "LESS": return result < 0;
    default: return result !== 0;
  }
}

function entryOrder(target: string, descending: boolean): (a: KeyValue, b: KeyValue) => number {
  const direction = descending ? -1 : 1;
  switch (target) {
    case "VALUE": return (a, b) => direction * Buffer.compare(a.value, b.value);
    case "CREATE": return (a, b) => direction * (Number(a.create_revision) - Number(b.create_revision));
    case "VERSION": return (a, b) => direction * (Number(a.version) - Number(b.version));
    default: return (a, b) => direction * (Number(a.mod_revision) - Number(b.mod_revision));
  }
}

/** Reads and writes of one request. Writes stay here until the whole request has succeeded. */
class View {
  private readonly staged = new Map<string, KeyValue | undefined>();
  readonly writes: Array<{ id: string; kv: KeyValue; deleted: boolean }> = [];
  readonly counts = { ranges: 0, puts: 0, deletes: 0, putBytes: 0 };

  constructor(private readonly store: MvccStore, private readonly index: KeyIndex, private readonly leaseExists: (id: bigint) => boolean) {}

  private get revision(): number { return this.store.current + (this.writes.length ? 1 : 0); }

  private lookup(id: string): KeyValue | undefined {
    if (this.staged.has(id)) return this.staged.get(id);
    const item = this.index.find(id);
    return item?.live ? item.versions[item.versions.length - 1]!.kv : undefined;
  }

  private count(start: string, stop: string | undefined, at: number): number {
    let count = this.index.count(start, stop, at);
    if (!at) {
      // A new key starts at version 1. Replacing a value leaves the count unchanged.
      for (const { id, deleted, kv } of this.writes) {
        if (id < start || stop !== undefined && id >= stop) continue;
        if (deleted) count--;
        else if (kv.version === "1") count++;
      }
    }
    return count;
  }

  /** Merge only the pending puts into the ordered index. An explicit past revision ignores the transaction's writes. */
  private scan(start: string, stop: string | undefined, at: number, descending: boolean, visit: (kv: KeyValue) => boolean): void {
    // Most range scans read the latest values without a transaction overlay.
    if (!at && !this.staged.size) {
      const read = (item: KeyItem) => !item.live || visit(item.versions[item.versions.length - 1]!.kv);
      if (descending) this.index.scanReverse(start, stop, read);
      else this.index.scan(start, stop, read);
      return;
    }
    const staged = !at && this.staged.size ? this.staged : undefined;
    const pending: Array<{ id: string; kv: KeyValue }> = [];
    if (staged) {
      for (const [id, kv] of staged) {
        if (kv && id >= start && (stop === undefined || id < stop)) pending.push({ id, kv });
      }
      pending.sort((a, b) => a.id < b.id ? -1 : 1);
      if (descending) pending.reverse();
    }
    let next = 0, scanning = true;
    const flush = (through?: string) => {
      while (scanning && next < pending.length) {
        const { id, kv } = pending[next]!;
        if (through !== undefined && (descending ? id < through : id > through)) break;
        scanning = visit(kv);
        next++;
      }
    };
    const read = (item: KeyItem) => {
      if (staged) {
        flush(item.id);
        // Both a put and a deletion hide the committed value.
        if (!scanning || staged.has(item.id)) return scanning;
      }
      const kv = at ? visibleAt(item, at)?.kv : item.live ? item.versions[item.versions.length - 1]!.kv : undefined;
      if (kv) scanning = visit(kv);
      return scanning;
    };
    if (descending) this.index.scanReverse(start, stop, read);
    else this.index.scan(start, stop, read);
    flush();
  }

  private all(key: Uint8Array, end: Uint8Array | undefined, revision = 0): KeyValue[] {
    const at = revision > 0 && revision < this.revision ? revision : 0, start = keyId(key);
    if (!end?.length) {
      const item = at ? this.index.find(start) : undefined;
      const kv = at ? item && visibleAt(item, at)?.kv : this.lookup(start);
      return kv ? [kv] : [];
    }
    const kvs: KeyValue[] = [];
    this.scan(start, rangeEndId(end), at, false, (kv) => { kvs.push(kv); return true; });
    return kvs;
  }

  range(request: RangeRequest): RangeResponse {
    this.counts.ranges++;
    validateRange(request);
    const revision = requestRevision(request.revision), limit = requestRevision(request.limit);
    if (revision > this.revision) throw errors.futureRevision();
    if (revision > 0 && revision < this.store.compacted) throw errors.compacted();
    const minMod = requestRevision(request.min_mod_revision), maxMod = requestRevision(request.max_mod_revision);
    const minCreate = requestRevision(request.min_create_revision), maxCreate = requestRevision(request.max_create_revision);
    const order = enumValue(request.sort_order, SORT_ORDERS), target = enumValue(request.sort_target, SORT_TARGETS);
    const filtered = minMod !== 0 || maxMod !== 0 || minCreate !== 0 || maxCreate !== 0;
    const matchesRevision = (kv: KeyValue): boolean => {
      const mod = Number(kv.mod_revision), create = Number(kv.create_revision);
      return (minMod === 0 || mod >= minMod) && (maxMod === 0 || mod <= maxMod) &&
        (minCreate === 0 || create >= minCreate) && (maxCreate === 0 || create <= maxCreate);
    };
    const end = request.range_end;
    let kvs: KeyValue[] = [], count = 0, more = false;
    if (!end?.length) {
      kvs = this.all(request.key, end, revision);
      count = kvs.length;
      if (request.count_only || filtered && kvs.length > 0 && !matchesRevision(kvs[0]!)) kvs = [];
    } else {
      const start = keyId(request.key), stop = rangeEndId(end);
      const at = revision > 0 && revision < this.revision ? revision : 0;
      if (request.count_only || target === "KEY") {
        count = this.count(start, stop, at);
        if (!request.count_only && count) {
          // A filtered page needs one extra match to know if more exist.
          const wanted = limit > 0 ? Math.min(limit + (filtered ? 1 : 0), count) : count;
          this.scan(start, stop, at, order === "DESCEND", (kv) => {
            if (!filtered || matchesRevision(kv)) kvs.push(kv);
            return kvs.length < wanted;
          });
          more = limit > 0 && (filtered ? kvs.length : count) > limit;
          if (filtered && more) kvs.pop();
        }
      } else {
        const compare = entryOrder(target, order === "DESCEND");
        // With NONE, etcd takes the first limit + 1 keys before sorting unless revision filters apply.
        const prefixOnly = order === "NONE" && limit > 0 && !filtered;
        // Sort in bounded batches. The cutoff can only improve, and scanning in key
        // order means that a later tie always loses to the last retained entry.
        const batch = limit > 1 && !prefixOnly ? Math.max(512, 2 * limit) : Infinity;
        let cutoff: KeyValue | undefined;
        let matched = 0;
        this.scan(start, stop, at, false, (kv) => {
          count++;
          if (filtered && !matchesRevision(kv)) return true;
          matched++;
          // Locks and elections ask for one creation revision. Keep the first key on ties.
          if (limit === 1) {
            if (!kvs.length || compare(kv, kvs[0]!) < 0) kvs[0] = kv;
          } else if (cutoff === undefined || compare(kv, cutoff) < 0) {
            kvs.push(kv);
            if (kvs.length === batch) {
              kvs.sort(compare);
              kvs.length = limit;
              cutoff = kvs[limit - 1];
            }
          }
          return !prefixOnly || matched <= limit;
        });
        if (kvs.length > 1) kvs.sort(compare);
        more = limit > 0 && matched > limit;
        if (more) {
          kvs.length = limit;
          if (prefixOnly) count = this.count(start, stop, at);
        }
      }
    }
    if (request.keys_only) kvs = kvs.map((kv) => ({ ...kv, value: EMPTY, ...(target === "VALUE" ? {} : { lease: "0" }) }));
    return { header: header(this.revision), kvs, more, count: `${count}` as `${bigint}` };
  }

  put(request: PutRequest): PutResponse {
    const id = keyId(request.key), old = this.lookup(id), kv = this.store.entry(request, old);
    this.counts.puts++;
    this.counts.putBytes += kv.key.length + kv.value.length;
    this.staged.set(id, kv);
    this.writes.push({ id, kv, deleted: false });
    return { header: header(this.revision), ...(request.prev_kv && old ? { prev_kv: old } : {}) };
  }

  delete(request: DeleteRequest): DeleteResponse {
    requireKey(request.key);
    this.counts.deletes++;
    const old = this.all(request.key, request.range_end), revision = this.store.current + 1;
    for (const kv of old) {
      const id = keyId(kv.key);
      this.staged.set(id, undefined);
      this.writes.push({ id, kv: tombstone(kv.key, revision), deleted: true });
    }
    return { header: header(this.revision), deleted: int64Text(old.length), prev_kvs: request.prev_kv ? old : [] };
  }

  plan(request: TxnRequest): PlannedTxn {
    const succeeded = (request.compare ?? []).every((cmp) => {
      const start = keyId(cmp.key);
      if (!cmp.range_end?.length) return compareKv(cmp, this.lookup(start));
      let matches: boolean | undefined;
      this.scan(start, rangeEndId(cmp.range_end), 0, false, (kv) => {
        matches = compareKv(cmp, kv);
        return matches;
      });
      return matches ?? compareKv(cmp, undefined);
    });
    const operations = (succeeded ? request.success : request.failure) ?? [];
    return {
      succeeded,
      operations: operations.map((op): PlannedOp => {
        if (op.request_range) return { kind: "range", request: op.request_range };
        if (op.request_put) return { kind: "put", request: op.request_put };
        if (op.request_delete_range) return { kind: "delete", request: op.request_delete_range };
        return { kind: "txn", plan: this.plan(op.request_txn!) };
      }),
    };
  }

  check(plan: PlannedTxn): void {
    for (const op of plan.operations) {
      if (op.kind === "txn") this.check(op.plan);
      else if (op.kind === "range") {
        const revision = requestRevision(op.request.revision);
        if (revision === 0) continue;
        if (revision > this.store.current) throw errors.futureRevision();
        if (revision < this.store.compacted) throw errors.compacted();
      } else if (op.kind === "put") {
        const request = op.request, lease = int64(request.lease);
        if (lease !== 0n && !this.leaseExists(lease)) throw errors.leaseNotFound();
        if ((request.ignore_value || request.ignore_lease) && !this.lookup(keyId(request.key))) {
          throw errors.keyNotFound();
        }
      }
    }
  }

  execute(plan: PlannedTxn, nested = false): TxnResponse {
    const responses: ResponseOp[] = plan.operations.map((op) => {
      switch (op.kind) {
        case "range": return { response_range: this.range(op.request) };
        case "put": return { response_put: this.put(op.request) };
        case "delete": return { response_delete_range: this.delete(op.request) };
        case "txn": return { response_txn: this.execute(op.plan, true) };
      }
    });
    return { header: nested ? {} as Header : header(this.revision), succeeded: plan.succeeded, responses };
  }
}

export class MvccStore {
  readonly metrics = { ranges: 0, puts: 0, deletes: 0, transactions: 0, putBytes: 0 };
  /** The latest revision and the last compacted one, as numbers. */
  current = 1;
  compacted = -1;
  private index = new KeyIndex();
  /** Every stored version in the order of the revisions. Reads of the history and the backend need this order. */
  private log: Version[] = [];
  private leases = new Map<string, Set<KeyItem>>();
  private retainedBytes = 0;
  private lastWrites = 0;
  private replayed: { start: number; limit: number; revision: number; compacted: number; events: Array<[bigint, WatchEvent[]]> } | undefined;
  private changes: { puts: Version[]; deletes: Version[] } | undefined;
  private hashes: HashResult[] = [];
  private compactFinished = -1;
  private readonly compactQueue: Compaction[] = [];
  private compaction: Promise<void> | undefined;
  private compactionController = new AbortController();
  private readonly compactionWaiters = new Set<{ revision: number; resolve: () => void; reject: (error: unknown) => void }>();
  private readonly compactBatch: number;
  private readonly compactSleep: number;

  constructor(private readonly leaseExists: (id: bigint) => boolean = () => false, readonly maxTxnOps = 128,
    _sharedBuffer = true, compaction: CompactionOptions = {}) {
    this.compactBatch = compaction.batchLimit || 1000;
    this.compactSleep = compaction.sleepMs || 10;
    if (!Number.isSafeInteger(this.compactBatch) || this.compactBatch < 1 || !Number.isSafeInteger(this.compactSleep) ||
      this.compactSleep < 1 || this.compactSleep > 2_147_483_647) throw new EtcdServerError("INVALID_OPTIONS", "Invalid compaction settings");
  }

  get revision(): bigint { return BigInt(this.current); }
  get compactRevision(): bigint { return BigInt(this.compacted); }
  /** The last compaction whose old versions are all removed. */
  get finishedCompactRevision(): bigint { return BigInt(this.compactFinished); }
  get sizeInBytes(): number { return this.retainedBytes; }
  get keyCount(): number { return this.index.live; }
  get lastCommitSize(): number { return this.lastWrites; }

  /** The position of the first version of this revision or a later one. */
  private logPosition(revision: number): number {
    let low = 0, high = this.log.length;
    while (low < high) {
      const middle = (low + high) >>> 1;
      if (this.log[middle]!.main < revision) low = middle + 1; else high = middle;
    }
    return low;
  }

  private observe({ ranges, puts, deletes, putBytes }: View["counts"]): void {
    this.metrics.ranges += ranges;
    this.metrics.puts += puts;
    this.metrics.deletes += deletes;
    this.metrics.putBytes += putBytes;
    if (ranges + puts + deletes > 1) this.metrics.transactions++;
  }

  private request<T>(run: (view: View) => T): T {
    const view = new View(this, this.index, this.leaseExists);
    try {
      const response = run(view);
      if (view.writes.length) this.commit(view.writes);
      return response;
    } finally { this.observe(view.counts); }
  }

  range(request: RangeRequest): RangeResponse { return this.request((view) => view.range(request)); }

  txn(request: TxnRequest, source: TxnSource = "request"): TxnResponse {
    // The receiving server enforces its configured limit before proposing the transaction.
    // Applying a committed entry must produce the same result on every member.
    validateTxn(request, Infinity, source);
    return this.request((view) => {
      const plan = view.plan(request);
      view.check(plan);
      return view.execute(plan);
    });
  }

  put(request: PutRequest): PutResponse { return this.request((view) => view.put(request)); }
  delete(request: DeleteRequest): DeleteResponse { return this.request((view) => view.delete(request)); }

  /** The entry that a put creates. */
  entry(request: PutRequest, old: KeyValue | undefined): KeyValue {
    validatePut(request);
    const requested = request.lease === undefined || request.lease === "0" ? 0n : int64(request.lease);
    if (requested !== 0n && !this.leaseExists(requested)) throw errors.leaseNotFound();
    if ((request.ignore_value || request.ignore_lease) && !old) throw errors.keyNotFound();
    const revision = `${this.current + 1}` as `${bigint}`;
    return {
      key: old?.key ?? Buffer.from(request.key),
      value: request.ignore_value ? old!.value : request.value?.length ? Buffer.from(request.value) : EMPTY,
      create_revision: old?.create_revision ?? revision, mod_revision: revision,
      version: old ? `${Number(old.version) + 1}` as `${bigint}` : "1",
      lease: request.ignore_lease ? old!.lease : requested === 0n ? "0" : int64Text(requested),
    };
  }

  /** The keys of one lease, or of all leases, in order. */
  leaseKeys(id?: bigint): Buffer[] {
    const items = id === undefined ? [...this.leases.values()].flatMap((set) => [...set]) : [...this.leases.get(id.toString()) ?? []];
    return items.sort((a, b) => a.id < b.id ? -1 : 1).map((item) => item.versions[item.versions.length - 1]!.kv.key);
  }

  deleteLease(id: bigint): void {
    const keys = this.leaseKeys(id);
    this.request((view) => { for (const key of keys) view.delete({ key }); });
  }

  private commit(writes: ReadonlyArray<{ id: string; kv: KeyValue; deleted: boolean }>): void {
    this.replayed = undefined;
    const main = this.current + 1;
    for (let sub = 0; sub < writes.length; sub++) {
      const { id, kv, deleted } = writes[sub]!;
      const version = this.append(this.index.find(id) ?? this.index.insert(id), kv, deleted, main, sub, false);
      this.changes?.puts.push(version);
    }
    this.current = main;
    this.lastWrites = writes.length;
  }

  private append(item: KeyItem, kv: KeyValue, deleted: boolean, main: number, sub: number, saved: boolean): Version {
    const last = item.versions[item.versions.length - 1], previous = last && !last.deleted ? last.kv : undefined;
    if (last) last.until = main;
    const version: Version = { item, kv, deleted, main, sub, until: Infinity, previous, saved, dropped: false };
    item.versions.push(version);
    this.log.push(version);
    this.retainedBytes += versionSize(kv);
    this.index.setLive(item, !deleted);
    if ((previous?.lease ?? "0") !== kv.lease) {
      if (previous && previous.lease !== "0") {
        const attached = this.leases.get(previous.lease);
        if (attached?.delete(item) && !attached.size) this.leases.delete(previous.lease);
      }
      if (kv.lease !== "0") {
        const attached = this.leases.get(kv.lease);
        if (attached) attached.add(item); else this.leases.set(kv.lease, new Set([item]));
      }
    }
    return version;
  }

  // History.

  history(revision = 0n): StoredVersion[] {
    const at = revision === 0n ? this.current : Number(revision);
    this.checkRevision(at);
    const versions: StoredVersion[] = [];
    for (const version of this.log) {
      if (version.main > at) break;
      if (version.item && survives(version, this.compacted)) versions.push({ kv: version.kv, deleted: version.deleted, sub: version.sub });
    }
    return versions;
  }

  private checkRevision(revision: number): void {
    if (revision > this.current) throw errors.futureRevision();
    if (revision > 0 && revision < this.compacted) throw errors.compacted();
  }

  /** The events of the first `limit` revisions from `start` on, one item for each. Callers share the result and must not change it. */
  replay(start: bigint, limit = Infinity): ReadonlyArray<[bigint, WatchEvent[]]> {
    const first = Number(start);
    if (first < this.compacted) throw errors.compacted();
    if (first > this.current) return [];
    const { replayed } = this;
    if (replayed?.start === first && replayed.limit === limit && replayed.revision === this.current && replayed.compacted === this.compacted) {
      return replayed.events;
    }
    const events: Array<[bigint, WatchEvent[]]> = [];
    let revision = -1;
    for (let i = this.logPosition(first); i < this.log.length; i++) {
      const version = this.log[i]!;
      if (!version.item) continue;
      const event = version.main > this.compacted ? toEvent(version) : { type: version.deleted ? "DELETE" as const : "PUT" as const, kv: version.kv };
      if (version.main === revision) events[events.length - 1]![1].push(event);
      else {
        if (events.length === limit) break;
        revision = version.main;
        events.push([BigInt(revision), [event]]);
      }
    }
    if (events.length <= 1000) this.replayed = { start: first, limit, revision: this.current, compacted: this.compacted, events };
    return events;
  }

  /** etcd's hash of the `key` bucket. `previous` is the compaction before the hashed revision. */
  private *hashing(log: readonly Version[], end: number, revision: number, previous: number, compacting: boolean): Generator<void, number> {
    const kept = (version: Version) => version.until > revision && (!version.deleted || compacting && version.main === revision);
    // etcd includes versions that wait for their removal when no key is left.
    let skip = false;
    for (let i = 0; i < end && !skip; i++) skip = kept(log[i]!);
    let hash = crc32c(Buffer.from("key")), scratch = Buffer.allocUnsafe(4096);
    for (let i = 0; i < end; i++) {
      if ((i & 255) === 255) yield;
      const version = log[i]!;
      // Some etcd versions remove a deletion at the compacted revision and others keep it, so no hash includes it.
      if (version.main <= previous && (!survives(version, previous) || skip && !kept(version) || version.deleted && version.main === previous)) continue;
      hash = crc32c(revisionKey(version.main, version.sub, version.deleted), hash);
      if (!version.item) continue;
      const kv = version.deleted ? { ...NO_KEY, key: version.kv.key } : version.kv, size = keyValueSize(kv);
      if (size > scratch.length) scratch = Buffer.allocUnsafe(size * 2);
      writeKeyValue(scratch, 0, kv);
      hash = crc32c(scratch, hash, size);
    }
    return hash;
  }

  /** etcd's `HashKV`. Other work runs in between, so that a large store does not block the member. */
  async hash(revision = 0n): Promise<HashResult> {
    const saved = this.hashes.find((entry) => entry.hash_revision === revision.toString());
    if (saved) return { ...saved };
    const at = Number(revision) || this.current;
    this.checkRevision(at);
    const compacted = this.compacted, run = this.hashing(this.log, this.logPosition(at + 1), at, compacted, false);
    let step = run.next(), started = performance.now();
    while (!step.done) {
      if (performance.now() - started > SLICE_MS) { await nextTurn(); started = performance.now(); }
      step = run.next();
    }
    return { hash: step.value, compact_revision: compacted.toString(), hash_revision: at.toString() };
  }

  compactHashes(): ReadonlyArray<HashResult> { return this.hashes.map((entry) => ({ ...entry })); }

  // Compaction.

  compact(revision: bigint): Header {
    const at = Number(revision);
    if (at > this.current) throw errors.futureRevision();
    if (at <= this.compacted) throw errors.compacted();
    this.scheduleCompaction(at);
    return header(this.current);
  }

  private scheduleCompaction(revision: number, resumed = false): void {
    this.replayed = undefined;
    this.compactQueue.push({ revision, previous: this.compacted, resumed });
    this.compacted = revision;
    this.startCompaction();
  }

  private startCompaction(): void {
    if (this.compaction || this.compactionController.signal.aborted || !this.compactQueue.length) return;
    const signal = this.compactionController.signal;
    const task = Promise.resolve().then(async () => {
      while (!signal.aborted && this.compactQueue.length) {
        await this.runCompaction(this.compactQueue[0]!, signal);
        if (signal.aborted) return;
        const { revision } = this.compactQueue.shift()!;
        this.compactFinished = revision;
        for (const waiter of this.compactionWaiters) {
          if (waiter.revision <= revision) { this.compactionWaiters.delete(waiter); waiter.resolve(); }
        }
      }
    }).catch((error: unknown) => {
      if (!signal.aborted) {
        this.compactionController.abort();
        for (const waiter of this.compactionWaiters) waiter.reject(error);
        this.compactionWaiters.clear();
      }
      throw error;
    }).finally(() => {
      if (this.compaction === task) { this.compaction = undefined; this.startCompaction(); }
    });
    this.compaction = task;
    void task.catch(() => {});
  }

  /** Removes what a compaction made unreadable, some versions at a time, and calculates the hash that members compare. */
  private async runCompaction({ revision, previous, resumed }: Compaction, signal: AbortSignal): Promise<void> {
    const log = this.log, end = this.logPosition(revision + 1), kept: Version[] = [];
    const run = this.hashing(log, end, revision, previous, true);
    let step = run.next(), started = performance.now();
    while (!step.done) {
      if (performance.now() - started > SLICE_MS) { await nextTurn(); started = performance.now(); if (signal.aborted) return; }
      step = run.next();
    }
    const pause = async () => {
      try { await sleep(this.compactSleep, undefined, { signal, ref: false }); }
      catch (error) { if (!signal.aborted) throw error; }
    };
    for (let i = 0; i < end; i++) {
      if (i && i % this.compactBatch === 0) { await pause(); if (signal.aborted) return; }
      const version = log[i]!;
      if (survives(version, revision)) { version.previous = undefined; kept.push(version); }
      else this.drop(version);
    }
    // Writes that arrived in the meantime are at the end of the log.
    for (let i = end; i < log.length; i++) kept.push(log[i]!);
    this.log = kept;
    // A part of what the hash covers was already gone when an interrupted compaction started again. Other members would differ.
    if (!resumed) this.hashes.push({ hash: step.value, compact_revision: previous.toString(), hash_revision: revision.toString() });
    if (this.hashes.length > 10) this.hashes.shift();
  }

  private drop(version: Version): void {
    version.dropped = true;
    if (version.saved) this.changes?.deletes.push(version);
    const item = version.item;
    if (!item) return;
    this.retainedBytes -= versionSize(version.kv);
    const { versions } = item;
    if (versions.length <= 64 && !item.stale) versions.shift();
    else if (++item.stale * 2 >= versions.length) { versions.splice(0, item.stale); item.stale = 0; }
    if (!versions.length) this.index.remove(item);
  }

  waitCompaction(revision = this.compactRevision): Promise<void> {
    const wanted = Number(revision);
    if (this.compactFinished >= wanted) return Promise.resolve();
    if (!this.compaction || this.compactionController.signal.aborted || wanted > this.compacted) {
      return Promise.reject(new Error("Compaction stopped"));
    }
    return new Promise((resolve, reject) => this.compactionWaiters.add({ revision: wanted, resolve, reject }));
  }

  stopCompaction(): void {
    this.compactionController.abort();
    for (const waiter of this.compactionWaiters) waiter.reject(new Error("Compaction stopped"));
    this.compactionWaiters.clear();
  }

  // The backend file.

  /** Starts to collect the changes for `takeChanges()`. */
  trackChanges(): void { this.changes ??= { puts: [], deletes: [] }; }

  get hasChanges(): boolean { return Boolean(this.changes && (this.changes.puts.length || this.changes.deletes.length)); }

  /** The changes of the `key` bucket since the last call, in the order of the bucket. */
  takeChanges(): RevisionChange[] {
    const changes = this.changes;
    if (!changes) return [];
    this.changes = { puts: [], deletes: [] };
    const { deletes } = changes, puts = changes.puts.filter((version) => !version.dropped);
    const result: RevisionChange[] = [];
    if (deletes.length) deletes.sort((a, b) => a.main - b.main || a.sub - b.sub);
    let next = 0;
    for (const version of puts) {
      while (next < deletes.length && (deletes[next]!.main - version.main || deletes[next]!.sub - version.sub) < 0) result.push(removal(deletes[next++]!));
      version.saved = true;
      result.push({ key: revisionKey(version.main, version.sub, version.deleted),
        value: version.deleted ? encodeTombstone(version.kv.key) : encodeKeyValue(version.kv) });
    }
    while (next < deletes.length) result.push(removal(deletes[next++]!));
    return result;
  }

  // Loading.

  private reset(): void {
    this.stopCompaction();
    this.compactionController = new AbortController();
    this.compaction = undefined;
    this.compactQueue.length = 0;
    this.hashes = [];
    this.index = new KeyIndex();
    this.log = [];
    this.leases = new Map();
    this.retainedBytes = 0;
    this.lastWrites = 0;
    this.replayed = undefined;
    if (this.changes) this.changes = { puts: [], deletes: [] };
  }

  /**
   * Replaces the contents. The versions come in the order of their revisions, and `saved` tells whether the backend file
   * has them. A version without a key only marks a revision, as `etcdutl snapshot restore --bump-revision` writes it.
   */
  load(versions: Iterable<{ kv?: KeyValue; deleted: boolean; main: number; sub: number }>, revision: number, compacted: number,
    finished = compacted, saved = false): void {
    this.reset();
    let latest = 1;
    for (const { kv, deleted, main, sub } of versions) {
      if (kv) {
        const id = keyId(kv.key);
        this.append(this.index.find(id) ?? this.index.insert(id), kv, deleted, main, sub, saved);
      } else this.log.push({ item: undefined, kv: NO_KEY, deleted: false, main, sub, until: main, previous: undefined, saved, dropped: false });
      latest = main;
    }
    this.current = Math.max(latest, revision, compacted);
    this.compacted = finished;
    this.compactFinished = finished;
    if (compacted > finished) this.scheduleCompaction(compacted, true);
  }

  snapshot(): MvccSnapshot {
    const entries: MvccSnapshot["entries"] = [];
    this.index.scan("", undefined, (item) => {
      const kept = item.versions.filter((version) => !version.dropped && survives(version, this.compacted));
      if (kept.length) entries.push([Buffer.from(item.id, "latin1").toString("base64"), kept.map(({ kv, deleted, sub }) => ({ kv, deleted, sub }))]);
    });
    return {
      revision: this.current.toString(), compactRevision: this.compacted.toString(), entries,
      events: this.compacted > this.current ? [] : this.replay(BigInt(Math.max(0, this.compacted))).map(([revision, events]) => [revision.toString(), [...events]]),
    };
  }

  restore(snapshot: MvccSnapshot): void {
    const versions = snapshot.entries.flatMap(([, history]) => history.map(({ kv, deleted, sub = 0 }) =>
      ({ kv: { ...kv, key: Buffer.from(kv.key), value: Buffer.from(kv.value) }, deleted, sub, main: safeRevision(kv.mod_revision) })));
    versions.sort((a, b) => a.main - b.main || a.sub - b.sub || Buffer.compare(a.kv.key, b.kv.key));
    const revision = safeRevision(snapshot.revision), marker = revision > Math.max(1, versions.at(-1)?.main ?? 0);
    this.load(marker ? [...versions, { main: revision, sub: 0, deleted: false }] : versions, revision, safeRevision(snapshot.compactRevision));
  }
}

function removal(version: Version): RevisionChange { return { key: revisionKey(version.main, version.sub, version.deleted) }; }
