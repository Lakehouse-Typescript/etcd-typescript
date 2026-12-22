import { inRange, int64 } from "./bytes.js";
import { errors } from "./errors.js";
import { hashKv } from "./hash.js";
import { setTimeout as sleep } from "node:timers/promises";
import type {
  Compare, DeleteRequest, DeleteResponse, Header, KeyValue, PutRequest, PutResponse,
  RangeRequest, RangeResponse, RequestOp, ResponseOp, TxnRequest, TxnResponse, WatchEvent,
} from "./messages.js";

interface Version { kv: KeyValue; deleted: boolean; sub: number }
interface Interval { key: Uint8Array; end?: Uint8Array }
interface Writes { puts: Map<string, Uint8Array>; deletes: Interval[] }
interface PlannedTxn { succeeded: boolean; operations: PlannedOp[] }
type PlannedOp =
  | { kind: "range"; request: RangeRequest }
  | { kind: "put"; request: PutRequest }
  | { kind: "delete"; request: DeleteRequest }
  | { kind: "txn"; plan: PlannedTxn };

export interface MvccSnapshot {
  revision: string;
  compactRevision: string;
  entries: Array<[string, Version[]]>;
  events: Array<[string, WatchEvent[]]>;
}

export type RevisionListener = (revision: bigint, events: readonly WatchEvent[]) => void;
export interface CompactionOptions { batchLimit?: number; sleepMs?: number }

function compactable(versions: readonly Version[], revision: bigint): number {
  if (revision < 0n) return 0;
  let low = 0, high = versions.length;
  while (low < high) {
    const mid = (low + high) >>> 1;
    if (int64(versions[mid]!.kv.mod_revision) <= revision) low = mid + 1;
    else high = mid;
  }
  if (!low) return 0;
  const last = versions[low - 1]!;
  return low - (last.deleted && int64(last.kv.mod_revision) < revision ? 0 : 1);
}

function copyKv(kv: KeyValue): KeyValue {
  return { ...kv, key: Buffer.from(kv.key), value: Buffer.from(kv.value) };
}

function versionSize(kv: KeyValue): number { return kv.key.length + kv.value.length + 64; }

function copyEvent(event: WatchEvent): WatchEvent {
  return {
    type: event.type, kv: copyKv(event.kv),
    ...(event.prev_kv === undefined ? {} : { prev_kv: copyKv(event.prev_kv) }),
  };
}

function keyId(key: Uint8Array): string { return Buffer.from(key).toString("base64"); }
function header(revision: bigint): Header { return { revision: revision.toString() }; }
function requireKey(key: Uint8Array | undefined): asserts key is Uint8Array {
  if (!key?.length) throw errors.emptyKey();
}

function enumValue(value: string | number | undefined, names: readonly string[]): string {
  if (value === undefined) return names[0]!;
  const name = typeof value === "number" ? names[value] : value;
  if (name === undefined || !names.includes(name)) throw errors.invalid("invalid enum value");
  return name;
}

export function validateRange(request: RangeRequest): void {
  requireKey(request.key);
  try {
    enumValue(request.sort_order, ["NONE", "ASCEND", "DESCEND"]);
    enumValue(request.sort_target, ["KEY", "VERSION", "CREATE", "MOD", "VALUE"]);
  } catch { throw errors.invalid("invalid sort option"); }
  for (const n of [request.limit, request.revision, request.min_mod_revision, request.max_mod_revision,
    request.min_create_revision, request.max_create_revision]) int64(n);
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

export function validateTxn(request: TxnRequest, budget = Infinity): void {
  const compares = request.compare ?? [], success = request.success ?? [], failure = request.failure ?? [];
  const size = Math.max(compares.length, success.length, failure.length);
  if (size > budget) throw errors.invalid("too many operations in txn request");
  for (const cmp of compares) {
    requireKey(cmp.key);
    enumValue(cmp.target, ["VERSION", "CREATE", "MOD", "VALUE", "LEASE"]);
    enumValue(cmp.result, ["EQUAL", "GREATER", "LESS", "NOT_EQUAL"]);
  }
  for (const op of [...success, ...failure]) {
    const count = [op.request_range, op.request_put, op.request_delete_range, op.request_txn]
      .filter((part) => part !== undefined).length;
    if (count !== 1) throw errors.keyNotFound();
    if (op.request_range) validateRange(op.request_range);
    if (op.request_put) validatePut(op.request_put);
    if (op.request_delete_range) requireKey(op.request_delete_range.key);
    if (op.request_txn) validateTxn(op.request_txn, budget - size);
  }
  validateWrites(success);
  validateWrites(failure);
}

function validateWrites(operations: RequestOp[]): Writes {
  const writes: Writes = { puts: new Map(), deletes: [] };
  for (const op of operations) {
    if (op.request_delete_range) {
      const d = op.request_delete_range;
      writes.deletes.push({ key: d.key, ...(d.range_end === undefined ? {} : { end: d.range_end }) });
    }
  }
  for (const op of operations) {
    if (!op.request_txn) continue;
    const a = validateWrites(op.request_txn.success ?? []);
    const b = validateWrites(op.request_txn.failure ?? []);
    for (const key of a.puts.values()) addPut(writes, key);
    for (const [id, key] of b.puts) if (!a.puts.has(id)) addPut(writes, key);
    writes.deletes.push(...a.deletes, ...b.deletes);
  }
  for (const op of operations) if (op.request_put) addPut(writes, op.request_put.key);
  return writes;
}

function hasWrites(request: TxnRequest): boolean {
  return [...request.success ?? [], ...request.failure ?? []].some((op) =>
    Boolean(op.request_put || op.request_delete_range || op.request_txn && hasWrites(op.request_txn)));
}

function compareNumbers(a: bigint, b: bigint): number { return a < b ? -1 : a > b ? 1 : 0; }

function compareKv(cmp: Compare, kv: KeyValue | undefined): boolean {
  const target = enumValue(cmp.target, ["VERSION", "CREATE", "MOD", "VALUE", "LEASE"]);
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
  switch (enumValue(cmp.result, ["EQUAL", "GREATER", "LESS", "NOT_EQUAL"])) {
    case "EQUAL": return result === 0;
    case "GREATER": return result > 0;
    case "LESS": return result < 0;
    default: return result !== 0;
  }
}

class View {
  readonly staged = new Map<string, KeyValue | undefined>();
  readonly events: WatchEvent[] = [];
  readonly counts = { ranges: 0, puts: 0, deletes: 0, putBytes: 0 };

  constructor(readonly store: MvccStore, readonly leaseExists: (id: bigint) => boolean) {}

  get revision(): bigint { return this.store.revision + (this.events.length ? 1n : 0n); }

  lookup(key: Uint8Array): KeyValue | undefined {
    const id = keyId(key);
    return this.staged.has(id) ? this.staged.get(id) : this.store.at(id, this.store.revision);
  }

  all(key: Uint8Array, end?: Uint8Array, revision = 0n): KeyValue[] {
    if (revision > this.revision) throw errors.futureRevision();
    if (revision > 0n && revision < this.store.compactRevision) throw errors.compacted();
    const current = revision <= 0n || revision === this.revision;
    const at = revision <= 0n ? this.store.revision : revision;
    const ids = new Set(this.store.idsInRange(key, end));
    if (current) for (const id of this.staged.keys()) ids.add(id);
    const kvs: KeyValue[] = [];
    for (const id of ids) {
      const kv = current && this.staged.has(id) ? this.staged.get(id) : this.store.at(id, at);
      if (kv && inRange(kv.key, key, end)) kvs.push(kv);
    }
    return kvs.sort((a, b) => Buffer.compare(a.key, b.key));
  }

  range(request: RangeRequest): RangeResponse {
    this.counts.ranges++;
    validateRange(request);
    const all = this.all(request.key, request.range_end, int64(request.revision));
    const count = all.length.toString();
    if (request.count_only) return { header: header(this.revision), kvs: [], more: false, count };
    const minMod = int64(request.min_mod_revision), maxMod = int64(request.max_mod_revision);
    const minCreate = int64(request.min_create_revision), maxCreate = int64(request.max_create_revision);
    const order = enumValue(request.sort_order, ["NONE", "ASCEND", "DESCEND"]);
    const target = enumValue(request.sort_target, ["KEY", "VERSION", "CREATE", "MOD", "VALUE"]);
    const limit = int64(request.limit);
    const defaultOrder = order === "NONE" || target === "KEY" && order === "ASCEND";
    const hasFilters = minMod !== 0n || maxMod !== 0n || minCreate !== 0n || maxCreate !== 0n;
    const candidates = defaultOrder && !hasFilters && limit > 0n && BigInt(all.length) > limit + 1n
      ? all.slice(0, Number(limit + 1n)) : all;
    const filtered = candidates.filter((kv) => {
      const mod = int64(kv.mod_revision), create = int64(kv.create_revision);
      return (minMod === 0n || mod >= minMod) && (maxMod === 0n || mod <= maxMod) &&
        (minCreate === 0n || create >= minCreate) && (maxCreate === 0n || create <= maxCreate);
    });
    if (target !== "KEY" || order === "DESCEND") {
      filtered.sort((a, b) => {
        let cmp: number;
        if (target === "KEY") cmp = Buffer.compare(a.key, b.key);
        else if (target === "VALUE") cmp = Buffer.compare(a.value, b.value);
        else {
          const field = target === "VERSION" ? "version" : target === "CREATE" ? "create_revision" : "mod_revision";
          cmp = compareNumbers(int64(a[field]), int64(b[field]));
        }
        return order === "DESCEND" ? -cmp : cmp;
      });
    }
    const more = limit > 0n && BigInt(filtered.length) > limit;
    const selected = more ? filtered.slice(0, Number(limit)) : filtered;
    const kvs = selected.map((kv) => {
      const copy = copyKv(kv);
      if (request.keys_only) {
        copy.value = Buffer.alloc(0);
        if (target !== "VALUE") copy.lease = "0";
      }
      return copy;
    });
    return { header: header(this.revision), kvs, more, count };
  }

  put(request: PutRequest): PutResponse {
    validatePut(request);
    const requestedLease = int64(request.lease);
    if (requestedLease !== 0n && !this.leaseExists(requestedLease)) throw errors.leaseNotFound();
    const old = this.lookup(request.key);
    if ((request.ignore_value || request.ignore_lease) && !old) throw errors.keyNotFound();
    const lease = request.ignore_lease ? int64(old?.lease) : requestedLease;
    const revision = this.store.revision + 1n;
    const kv: KeyValue = {
      key: Buffer.from(request.key),
      value: Buffer.from(request.ignore_value ? old!.value : request.value ?? []),
      create_revision: old?.create_revision ?? revision.toString(),
      mod_revision: revision.toString(), version: (int64(old?.version) + 1n).toString(),
      lease: lease.toString(),
    };
    this.counts.puts++;
    this.counts.putBytes += kv.key.length + kv.value.length;
    this.staged.set(keyId(kv.key), kv);
    this.events.push({ type: "PUT", kv, ...(old === undefined ? {} : { prev_kv: old }) });
    return { header: header(revision), ...(request.prev_kv && old ? { prev_kv: copyKv(old) } : {}) };
  }

  delete(request: DeleteRequest): DeleteResponse {
    requireKey(request.key);
    this.counts.deletes++;
    const old = this.all(request.key, request.range_end);
    const revision = this.store.revision + 1n;
    for (const kv of old) {
      const tombstone: KeyValue = {
        key: Buffer.from(kv.key), value: Buffer.alloc(0), create_revision: "0",
        mod_revision: revision.toString(), version: "0", lease: "0",
      };
      this.staged.set(keyId(kv.key), undefined);
      this.events.push({ type: "DELETE", kv: tombstone, prev_kv: kv });
    }
    return {
      header: header(this.revision), deleted: String(old.length),
      prev_kvs: request.prev_kv ? old.map(copyKv) : [],
    };
  }

  plan(request: TxnRequest): PlannedTxn {
    const succeeded = (request.compare ?? []).every((cmp) => {
      const kvs = this.all(cmp.key, cmp.range_end, this.store.revision);
      return kvs.length ? kvs.every((kv) => compareKv(cmp, kv)) : compareKv(cmp, undefined);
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
        const revision = int64(op.request.revision);
        if (revision === 0n) continue;
        if (revision > this.store.revision) throw errors.futureRevision();
        if (revision < this.store.compactRevision) throw errors.compacted();
      } else if (op.kind === "put") {
        const request = op.request, lease = int64(request.lease);
        if (lease !== 0n && !this.leaseExists(lease)) throw errors.leaseNotFound();
        if ((request.ignore_value || request.ignore_lease) && !this.store.at(keyId(request.key), this.store.revision)) {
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
  private histories = new Map<string, Version[]>();
  private keys: Buffer[] = [];
  private eventHistory = new Map<string, WatchEvent[]>();
  private eventRevisions: bigint[] = [];
  private listeners = new Set<RevisionListener>();
  private currentRevision = 1n;
  private compacted = -1n;
  private retainedBytes = 0;
  private liveKeys = 0;
  private hashes: Array<ReturnType<typeof hashKv>> = [];
  private compactFinished = -1n;
  private compactRequested = -1n;
  private compaction: Promise<void> | undefined;
  private compactionController = new AbortController();
  private readonly compactionWaiters = new Set<{ revision: bigint; resolve: () => void; reject: (error: unknown) => void }>();
  private readonly compactBatch: number;
  private readonly compactSleep: number;

  constructor(private readonly leaseExists: (id: bigint) => boolean = () => false, readonly maxTxnOps = 128,
    private readonly sharedBuffer = true, compaction: CompactionOptions = {}) {
    this.compactBatch = compaction.batchLimit || 1000;
    this.compactSleep = compaction.sleepMs || 10;
    if (!Number.isSafeInteger(this.compactBatch) || this.compactBatch < 1 || !Number.isSafeInteger(this.compactSleep) ||
      this.compactSleep < 1 || this.compactSleep > 2_147_483_647) throw new Error("Invalid compaction settings");
  }

  get revision(): bigint { return this.currentRevision; }
  get compactRevision(): bigint { return this.compacted; }
  get sizeInBytes(): number { return this.retainedBytes; }
  get keyCount(): number { return this.liveKeys; }
  get lastCommitSize(): number { return this.eventHistory.get(this.currentRevision.toString())?.length ?? 0; }
  ids(): IterableIterator<string> { return this.histories.keys(); }

  private keyPosition(key: Uint8Array): number {
    let low = 0, high = this.keys.length;
    while (low < high) {
      const mid = Math.floor((low + high) / 2);
      if (Buffer.compare(this.keys[mid]!, key) < 0) low = mid + 1;
      else high = mid;
    }
    return low;
  }

  *idsInRange(start: Uint8Array, end?: Uint8Array): IterableIterator<string> {
    if (!end?.length) {
      const id = keyId(start);
      if (this.histories.has(id)) yield id;
      return;
    }
    const unbounded = end.length === 1 && end[0] === 0;
    for (let i = this.keyPosition(start); i < this.keys.length; i++) {
      const key = this.keys[i]!;
      if (!unbounded && Buffer.compare(key, end) >= 0) break;
      yield keyId(key);
    }
  }

  at(id: string, revision: bigint): KeyValue | undefined {
    const versions = this.histories.get(id);
    if (!versions) return undefined;
    let low = 0, high = versions.length;
    while (low < high) {
      const mid = (low + high) >>> 1;
      if (int64(versions[mid]!.kv.mod_revision) <= revision) low = mid + 1;
      else high = mid;
    }
    const version = versions[low - 1];
    return version && !version.deleted ? version.kv : undefined;
  }

  private observe(view: View): void {
    const { ranges, puts, deletes, putBytes } = view.counts;
    this.metrics.ranges += ranges;
    this.metrics.puts += puts;
    this.metrics.deletes += deletes;
    this.metrics.putBytes += putBytes;
    if (ranges + puts + deletes > 1) this.metrics.transactions++;
  }

  range(request: RangeRequest): RangeResponse {
    const view = new View(this, this.leaseExists);
    try { return view.range(request); } finally { this.observe(view); }
  }

  hash(revision = 0n): ReturnType<typeof hashKv> {
    return this.hashes.find((entry) => entry.hash_revision === revision.toString()) ?? hashKv(this, revision);
  }

  compactHashes(): ReadonlyArray<ReturnType<typeof hashKv>> {
    return this.hashes.map((entry) => ({ ...entry }));
  }

  history(revision = 0n): ReadonlyArray<Version> {
    const at = revision === 0n ? this.currentRevision : revision;
    if (at > this.currentRevision) throw errors.futureRevision();
    if (at > 0n && at < this.compacted) throw errors.compacted();
    const versions: Version[] = [];
    for (const history of this.histories.values()) {
      for (const version of history.slice(compactable(history, this.compacted))) {
        if (int64(version.kv.mod_revision) <= at) versions.push(version);
      }
    }
    return versions.sort((a, b) => compareNumbers(int64(a.kv.mod_revision), int64(b.kv.mod_revision)) ||
      a.sub - b.sub || Buffer.compare(a.kv.key, b.kv.key));
  }

  txn(request: TxnRequest): TxnResponse {
    // The receiving server enforces its configured limit before proposing the transaction.
    // Applying a committed entry must produce the same result on every member.
    validateTxn(request);
    let readStore: MvccStore = this;
    if (!this.sharedBuffer && hasWrites(request)) {
      readStore = new MvccStore(this.leaseExists, this.maxTxnOps);
      readStore.restore(this.snapshot());
    }
    const view = new View(readStore, this.leaseExists);
    try {
      const plan = view.plan(request);
      view.check(plan);
      const response = view.execute(plan);
      if (view.events.length) this.commit(view);
      return response;
    } finally { this.observe(view); }
  }

  put(request: PutRequest): PutResponse {
    const view = new View(this, this.leaseExists);
    try {
      const response = view.put(request);
      if (view.events.length) this.commit(view);
      return response;
    } finally { this.observe(view); }
  }

  delete(request: DeleteRequest): DeleteResponse {
    const view = new View(this, this.leaseExists);
    try {
      const response = view.delete(request);
      if (view.events.length) this.commit(view);
      return response;
    } finally { this.observe(view); }
  }

  deleteLease(id: bigint): void {
    const view = new View(this, this.leaseExists);
    for (const kv of view.all(Buffer.from([0]), Buffer.from([0]))) {
      if (int64(kv.lease) === id) view.delete({ key: kv.key });
    }
    if (view.events.length) this.commit(view);
    this.observe(view);
  }

  private commit(view: View): void {
    const revision = this.currentRevision + 1n;
    for (const [sub, event] of view.events.entries()) {
      if (event.type === "DELETE") this.liveKeys--;
      else if (!event.prev_kv) this.liveKeys++;
      const id = keyId(event.kv.key);
      let versions = this.histories.get(id);
      if (!versions) {
        versions = [];
        this.keys.splice(this.keyPosition(event.kv.key), 0, Buffer.from(event.kv.key));
      }
      versions.push({ kv: copyKv(event.kv), deleted: event.type === "DELETE", sub });
      this.retainedBytes += versionSize(event.kv);
      this.histories.set(id, versions);
    }
    this.currentRevision = revision;
    const events = view.events.map(copyEvent);
    this.eventHistory.set(revision.toString(), events);
    this.eventRevisions.push(revision);
    for (const listener of this.listeners) {
      try { listener(revision, events.map(copyEvent)); } catch { /* A watcher cannot interrupt a commit. */ }
    }
  }

  subscribe(listener: RevisionListener): () => void {
    this.listeners.add(listener);
    return () => { this.listeners.delete(listener); };
  }

  replay(start: bigint): Array<[bigint, WatchEvent[]]> {
    if (start < this.compacted) throw errors.compacted();
    let low = 0, high = this.eventRevisions.length;
    while (low < high) {
      const mid = Math.floor((low + high) / 2);
      if (this.eventRevisions[mid]! < start) low = mid + 1;
      else high = mid;
    }
    return this.eventRevisions.slice(low).map((revision) =>
      [revision, this.eventHistory.get(revision.toString())!.map(copyEvent)]);
  }

  compact(revision: bigint): Header {
    if (revision > this.currentRevision) throw errors.futureRevision();
    if (revision <= this.compacted) throw errors.compacted();
    this.hashes.push(hashKv(this, revision, true));
    if (this.hashes.length > 10) this.hashes.shift();
    this.compacted = revision;
    for (const [rev, events] of this.eventHistory) {
      if (int64(rev) < revision) this.eventHistory.delete(rev);
      else if (int64(rev) === revision) this.eventHistory.set(rev, events.map(({ type, kv }) => ({ type, kv })));
    }
    this.eventRevisions = this.eventRevisions.filter((rev) => rev >= revision);
    this.compactRequested = revision;
    this.startCompaction();
    return header(this.currentRevision);
  }

  private startCompaction(): void {
    if (this.compaction || this.compactionController.signal.aborted || this.compactFinished >= this.compactRequested) return;
    const signal = this.compactionController.signal;
    const task = Promise.resolve().then(async () => {
      while (!signal.aborted && this.compactFinished < this.compactRequested) {
        const revision = this.compactRequested, keys = [...this.histories.keys()];
        let index = 0;
        while (index < keys.length && !signal.aborted) {
          let remaining = this.compactBatch;
          while (index < keys.length && remaining > 0) {
            const id = keys[index]!, versions = this.histories.get(id);
            if (!versions) { index++; remaining--; continue; }
            const count = compactable(versions, revision), remove = Math.min(count, remaining);
            if (remove) {
              for (const version of versions.splice(0, remove)) this.retainedBytes -= versionSize(version.kv);
              if (!versions.length) {
                this.histories.delete(id);
                this.keys.splice(this.keyPosition(Buffer.from(id, "base64")), 1);
              }
            }
            remaining -= Math.max(1, remove);
            if (remove === count) index++;
          }
          if (index < keys.length) {
            try { await sleep(this.compactSleep, undefined, { signal, ref: false }); }
            catch (error) { if (!signal.aborted) throw error; }
          }
        }
        if (!signal.aborted) {
          this.compactFinished = revision;
          for (const waiter of this.compactionWaiters) {
            if (waiter.revision <= revision) { this.compactionWaiters.delete(waiter); waiter.resolve(); }
          }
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

  waitCompaction(revision = this.compacted): Promise<void> {
    if (this.compactFinished >= revision) return Promise.resolve();
    if (!this.compaction || this.compactionController.signal.aborted || revision > this.compactRequested) {
      return Promise.reject(new Error("Compaction stopped"));
    }
    return new Promise((resolve, reject) => this.compactionWaiters.add({ revision, resolve, reject }));
  }

  stopCompaction(): void {
    this.compactionController.abort();
    for (const waiter of this.compactionWaiters) waiter.reject(new Error("Compaction stopped"));
    this.compactionWaiters.clear();
  }

  snapshot(): MvccSnapshot {
    return {
      revision: this.currentRevision.toString(), compactRevision: this.compacted.toString(),
      entries: [...this.histories].flatMap(([id, versions]): MvccSnapshot["entries"] => {
        const kept = versions.slice(compactable(versions, this.compacted));
        return kept.length ? [[id, kept.map((v) => ({ ...v, kv: copyKv(v.kv) }))]] : [];
      }),
      events: [...this.eventHistory].map(([rev, events]) => [rev, events.map(copyEvent)]),
    };
  }

  restore(snapshot: MvccSnapshot): void {
    this.stopCompaction();
    this.compactionController = new AbortController();
    this.compaction = undefined;
    this.hashes = [];
    this.currentRevision = int64(snapshot.revision);
    this.compacted = int64(snapshot.compactRevision);
    this.compactFinished = this.compacted;
    this.compactRequested = this.compacted;
    this.histories = new Map(snapshot.entries.map(([id, versions]) =>
      [id, versions.map((v) => ({ ...v, sub: v.sub ?? 0, kv: copyKv(v.kv) }))]));
    this.keys = [...this.histories.values()].filter((versions) => versions.length > 0)
      .map((versions) => Buffer.from(versions[0]!.kv.key)).sort(Buffer.compare);
    this.retainedBytes = 0;
    this.liveKeys = 0;
    for (const versions of this.histories.values()) {
      for (const version of versions) this.retainedBytes += versionSize(version.kv);
      if (versions.length && !versions.at(-1)?.deleted) this.liveKeys++;
    }
    this.eventHistory = new Map(snapshot.events.map(([rev, events]) => [rev, events.map(copyEvent)]));
    this.eventRevisions = [...this.eventHistory.keys()].map(BigInt).sort(compareNumbers);
  }
}
