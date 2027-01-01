import { leaseNow } from "../core/lease-clock.js";
import { EtcdError, RpcCode, EtcdServerError } from "../core/errors.js";
import { EtcdState } from "../core/state.js";
import { DEFAULT_BACKEND_QUOTA_BYTES } from "../core/quota.js";
import type { Histogram } from "../core/metrics.js";
import { tokenProvider, type AuthTokenOptions, type TokenProvider } from "../core/tokens.js";
import { encodeRequestBody, encodeRequestHeader } from "./requests.js";
import { RaftStorage, type SnapshotPosition } from "./storage.js";
import { exportEtcdSnapshot } from "../storage/export.js";
import { applyConfChange, bootstrapWire, decodeLogEntry, encodeLogValue, memberContext } from "./log-codec.js";
import { decodeConfChange, encodeConfChange, type RaftWireEntry } from "./codec.js";
import type { FreelistType } from "../storage/bolt.js";
import type {
  AppendRequest, AppendResponse, Configuration, HardState, LogEntry, LogValue, Member,
  NodeIdentity, OpenBackend, Operation, PeerTransport, ProposalResult, ReceivedSnapshot, Snapshot,
  SnapshotResponse, VoteRequest, VoteResponse,
} from "./types.js";

type Role = "follower" | "candidate" | "leader";
const PEER_PROBE_INTERVAL_MS = 500;
const RECONFIG_HEALTH_INTERVAL_MS = 5000;
const MAX_APPEND_ENTRIES = 1024;
const MAX_APPEND_BYTES = 1024 * 1024;
// Applied writes only need their original wire bytes for replication. Decode on
// demand for transports that also consume the structured command.
function appliedEntry(entry: LogEntry): LogEntry {
  if (!entry.wire || entry.value.kind !== "command") return entry;
  const kind = entry.value.entry.command.kind;
  if (kind !== "put" && kind !== "txn") return entry;
  const { index, term, wire, requestId } = entry;
  return {
    index, term, wire, ...(requestId ? { requestId } : {}),
    get value() { return decodeLogEntry({ index, term, ...wire }).value; },
  };
}

interface Pending {
  resolve: (result: ProposalResult) => void;
  reject: (error: Error) => void;
  timer: NodeJS.Timeout;
}
interface AppliedWaiter { index: number; resolve: () => void; reject: (error: Error) => void; timer: NodeJS.Timeout }

export interface RaftOptions {
  directory: string;
  walDir?: string;
  identity: NodeIdentity;
  transport: PeerTransport;
  joining?: boolean;
  forceNewCluster?: boolean;
  preVote?: boolean;
  initialElectionTickAdvance?: boolean;
  downgradeCheckTimeMs?: number;
  heartbeatMs?: number;
  electionMinMs?: number;
  electionMaxMs?: number;
  snapshotCount?: number;
  snapshotCatchupEntries?: number;
  backendBatchIntervalMs?: number;
  backendBatchLimit?: number;
  unsafeNoFsync?: boolean;
  memoryMlock?: boolean;
  freelistType?: FreelistType;
  bootstrapDefragThresholdMegabytes?: number;
  compactionBatchLimit?: number;
  compactionSleepIntervalMs?: number;
  warningApplyDurationMs?: number;
  requestTimeoutMs?: number;
  maxRequestBytes?: number;
  maxTxnOps?: number;
  maxSnapshots?: number;
  maxWals?: number;
  maxLearners?: number;
  strictReconfigCheck?: boolean;
  quotaBackendBytes?: number;
  leaseCheckpoint?: boolean;
  leaseCheckpointIntervalMs?: number;
  fastLeaseKeepAlive?: boolean;
  priorityRequest?: boolean;
  txnModeWriteWithSharedBuffer?: boolean;
  authToken?: AuthTokenOptions;
  bcryptCost?: number;
  watchProgressNotifyIntervalMs?: number;
  log?: (event: string, fields: Record<string, unknown>) => void;
}

export class NotLeaderError extends EtcdError {
  constructor(readonly leaderId: string | null) {
    super(RpcCode.Unavailable, "etcdserver: not leader");
    this.name = "NotLeaderError";
  }
}

function copyConfig(config: Configuration): Configuration {
  return { members: config.members.map((m) => ({ ...m, peerUrls: [...m.peerUrls], clientUrls: [...m.clientUrls] })),
    ...(config.removed?.length ? { removed: [...config.removed] } : {}) };
}

function olderVersion(next: string, previous: string): boolean {
  const a = /^(\d+)\.(\d+)\.(\d+)$/.exec(next);
  const b = /^(\d+)\.(\d+)\.(\d+)$/.exec(previous);
  if (!a || !b) return false;
  for (let i = 1; i <= 3; i++) {
    if (Number(a[i]) !== Number(b[i])) return Number(a[i]) < Number(b[i]);
  }
  return false;
}

function validateConfig(config: Configuration): void {
  const ids = new Set<string>(), urls = new Map<string, string>();
  if (!config.members.some((m) => !m.learner)) throw new EtcdError(RpcCode.FailedPrecondition, "cluster needs a voter");
  for (const member of config.members) {
    if (!/^\d+$/.test(member.id) || BigInt(member.id) <= 0n || BigInt(member.id) >= 1n << 64n || ids.has(member.id)) {
      throw new EtcdError(RpcCode.InvalidArgument, "invalid or duplicate member ID");
    }
    ids.add(member.id);
    for (const url of member.peerUrls) {
      if (urls.has(url) && urls.get(url) !== member.id) throw new EtcdError(RpcCode.FailedPrecondition, "etcdserver: Peer URLs already exists");
      urls.set(url, member.id);
    }
  }
}

function isReconfiguration({ value }: LogEntry): boolean { return value.kind === "configuration" || value.kind === "confChange"; }

function unavailable(): EtcdError { return new EtcdError(RpcCode.Unavailable, "etcdserver: member is unavailable"); }
function storageFailure(): EtcdError { return new EtcdError(RpcCode.Unavailable, "etcdserver: storage failure, restart required"); }

/**
 * Lets concurrent calls share one run. A call never joins a run that started before it, because that run can miss
 * what the caller has to see. It does not wait much longer than `patienceMs` for a run that hangs.
 */
class SharedRun<T> {
  private running: Promise<unknown> | undefined;
  private waiting: Promise<T> | undefined;
  constructor(private readonly run: () => Promise<T>, private readonly patienceMs: number) {}

  call(): Promise<T> {
    if (this.waiting) return this.waiting;
    if (!this.running) return this.start();
    const { running } = this;
    return this.waiting = new Promise<void>((resolve) => {
      const timer = setTimeout(resolve, this.patienceMs);
      void running.then(() => { clearTimeout(timer); resolve(); });
    }).then(() => { this.waiting = undefined; return this.start(); });
  }

  private start(): Promise<T> {
    const result = this.run(), running = this.running = result.then(() => {}, () => {}).then(() => {
      if (this.running === running) this.running = undefined;
    });
    return result;
  }
}

export function exceedsRequestLimit(applied: number, committed: number, priorityEnabled: boolean, leaseRevoke: boolean): boolean {
  const limit = priorityEnabled && leaseRevoke ? 10_000 : 5_000;
  return committed > applied + limit;
}

export class Raft {
  readonly metrics = { leaderChanges: 0, proposalsFailed: 0 };
  readonly state: EtcdState;
  readonly initialized: boolean;
  readonly maxRequestBytes: number;
  readonly quotaBackendBytes: number;
  readonly watchProgressNotifyIntervalMs: number;
  readonly tokens: TokenProvider;
  readonly bcryptCost: number;
  readonly id: string;
  readonly clusterId: string;
  private readonly storage: RaftStorage;
  private readonly appliedListeners = new Set<() => void>();
  private readonly fatalListeners = new Set<(error: unknown) => void>();
  private readonly appliedWaiters = new Set<AppliedWaiter>();
  private retiring = false;
  private hard: HardState;
  private entries: LogEntry[];
  /** The last snapshot in the WAL. `entries` follow `logBase`, which can be earlier, so that slow members can catch up. */
  private snap: { index: number; term: number } | undefined;
  private logBase = 0;
  private logBaseTerm = 0;
  private config: Configuration;
  private applied = 0;
  private role: Role = "follower";
  private leader: string | null = null;
  private joining: boolean;
  private stopped = false;
  private fatal = false;
  private electionTimer: NodeJS.Timeout | undefined;
  private electionDeadline = 0;
  private initialElectionDeadline = 0;
  private initialElectionAdvanced = false;
  private heartbeatTimer: NodeJS.Timeout | undefined;
  private expiryTimer: NodeJS.Timeout | undefined;
  private versionTimer: NodeJS.Timeout | undefined;
  private downgradeTimer: NodeJS.Timeout | undefined;
  private peerProbeTimer: NodeJS.Timeout | undefined;
  private readonly peerProbeController = new AbortController();
  private readonly peerProbes = new Set<string>();
  private readonly peerHealth = new Map<string, { since: number; last: number; urls: string }>();
  private backendTimer: NodeJS.Timeout | undefined;
  private checkingVersion = false;
  private readonly pending = new Map<number, Pending>();
  private readonly pendingRequests = new Map<string, Pending>();
  private lastContact = 0;
  private electionEpoch = 0;
  private leaderSince = 0;
  private lastLeaderSeen: string | null = null;
  private promotedTerm = 0;
  private readonly lastAck = new Map<string, number>();
  private readonly activeSince = new Map<string, number>();
  private readonly next = new Map<string, number>();
  private readonly matched = new Map<string, number>();
  private readonly replicating = new Set<string>();
  /** The busy members with a heartbeat on its way. */
  private readonly contacting = new Set<string>();
  private readonly expiring = new Map<string, number>();
  private readonly leaseCheckpoints = new Map<string, number>();
  private readonly leaseCheckpointInterval: number;
  private checkpointingLeases = false;
  private readonly heartbeatMs: number;
  private readonly electionMin: number;
  private readonly electionMax: number;
  private readonly snapshotCount: number;
  private readonly snapshotCatchupEntries: number;
  private readonly backendBatchInterval: number;
  private readonly backendBatchLimit: number;
  private readonly warningApplyDuration: number;
  private readonly timeout: number;
  private readonly maxLearners: number;
  private readonly strictReconfigCheck: boolean;
  private readonly log: NonNullable<RaftOptions["log"]>;
  private backendPending = 0;
  /** The WAL write that runs, and the one that starts after it. */
  private flushing: Promise<void> | undefined;
  private nextFlush: Promise<void> | undefined;
  private durableTerm: number;
  private replicationScheduled = false;
  /** Operations on the backend file run one after another. */
  private backendQueue: Promise<void> = Promise.resolve();
  private backendOperations = 0;
  private nextCommit: Promise<void> | undefined;
  private snapshotTask: Promise<void> | undefined;
  private closed: Promise<void> | undefined;
  private readonly readIndexes: SharedRun<number>;
  private readonly localReads: SharedRun<void>;

  constructor(private readonly options: RaftOptions) {
    validateConfig(options.identity.genesis);
    this.tokens = tokenProvider(options.authToken);
    const cost = options.bcryptCost ?? 10;
    this.bcryptCost = Number.isInteger(cost) && cost >= 4 && cost <= 31 ? cost : 10;
    this.id = options.identity.memberId;
    this.clusterId = options.identity.clusterId;
    this.maxRequestBytes = options.maxRequestBytes ?? 1_572_864;
    this.quotaBackendBytes = options.quotaBackendBytes || DEFAULT_BACKEND_QUOTA_BYTES;
    const maxTxnOps = options.maxTxnOps ?? 128;
    const maxSnapshots = options.maxSnapshots ?? 5, maxWals = options.maxWals ?? 5;
    this.maxLearners = options.maxLearners ?? 1;
    this.strictReconfigCheck = options.strictReconfigCheck ?? true;
    const progressInterval = options.watchProgressNotifyIntervalMs ?? 600_000;
    this.leaseCheckpointInterval = options.leaseCheckpointIntervalMs ?? 300_000;
    if (!Number.isSafeInteger(this.maxRequestBytes) || this.maxRequestBytes < 0 || this.maxRequestBytes > 2_146_959_359 ||
      (options.quotaBackendBytes !== undefined && !Number.isSafeInteger(options.quotaBackendBytes)) ||
      !Number.isSafeInteger(this.leaseCheckpointInterval) || this.leaseCheckpointInterval < 1 ||
      !Number.isSafeInteger(maxTxnOps) || maxTxnOps < 0 || !Number.isSafeInteger(maxSnapshots) || maxSnapshots < 0 ||
      !Number.isSafeInteger(maxWals) || maxWals < 0 || !Number.isSafeInteger(progressInterval) || progressInterval < 0 ||
      !Number.isSafeInteger(this.maxLearners) || this.maxLearners < 0 ||
      progressInterval > 2_147_483_647) throw new EtcdServerError("INVALID_OPTIONS", "Invalid server limits");
    this.watchProgressNotifyIntervalMs = progressInterval ? Math.max(100, progressInterval) : 600_000;
    this.heartbeatMs = options.heartbeatMs ?? 100;
    this.electionMin = options.electionMinMs ?? 1000;
    this.electionMax = options.electionMaxMs ?? this.electionMin * 2;
    this.snapshotCount = options.snapshotCount ?? 10_000;
    this.snapshotCatchupEntries = options.snapshotCatchupEntries ?? 5000;
    this.backendBatchInterval = options.backendBatchIntervalMs || 100;
    this.backendBatchLimit = options.backendBatchLimit || 10_000;
    this.warningApplyDuration = options.warningApplyDurationMs ?? 100;
    const downgradeInterval = options.downgradeCheckTimeMs ?? 5000;
    if (!Number.isSafeInteger(downgradeInterval) || downgradeInterval < 0 || downgradeInterval > 2_147_483_647) {
      throw new EtcdServerError("INVALID_OPTIONS", "Invalid downgrade check interval");
    }
    this.timeout = options.requestTimeoutMs ?? 5000;
    this.readIndexes = new SharedRun(() => this.confirmRead(this.hard.term), this.heartbeatMs);
    this.localReads = new SharedRun(async () => {
      const result = await this.execute({ kind: "apply", entry: { command: { kind: "barrier" } } });
      await this.waitApplied(result.index);
    }, this.heartbeatMs);
    this.log = options.log ?? (() => {});
    if (![this.heartbeatMs, this.electionMin, this.electionMax].every(Number.isSafeInteger) ||
      this.heartbeatMs < 1 || this.electionMin < this.heartbeatMs * 3 ||
      this.electionMax <= this.electionMin || this.snapshotCount < 1 || this.snapshotCatchupEntries < 0 || this.timeout < 1) throw new EtcdServerError("INVALID_OPTIONS", "Invalid Raft timing");
    if ((options.backendBatchIntervalMs !== undefined && !Number.isSafeInteger(options.backendBatchIntervalMs)) ||
      (options.backendBatchLimit !== undefined && !Number.isSafeInteger(options.backendBatchLimit)) ||
      !Number.isSafeInteger(this.backendBatchInterval) || this.backendBatchInterval < 1 || this.backendBatchInterval > 2_147_483_647 ||
      !Number.isSafeInteger(this.backendBatchLimit) || this.backendBatchLimit < 1) throw new EtcdServerError("INVALID_OPTIONS", "Invalid backend batch settings");
    const electionTicks = Math.floor(this.electionMin / this.heartbeatMs);
    const minLeaseTtl = BigInt(Math.ceil(Math.floor(3 * electionTicks / 2) * this.heartbeatMs / 1000));
    this.state = new EtcdState(maxTxnOps, this.bcryptCost, minLeaseTtl, options.txnModeWriteWithSharedBuffer, {
      ...(options.compactionBatchLimit === undefined ? {} : { batchLimit: options.compactionBatchLimit }),
      ...(options.compactionSleepIntervalMs === undefined ? {} : { sleepMs: options.compactionSleepIntervalMs }),
    });
    const defragThreshold = options.bootstrapDefragThresholdMegabytes ?? 0;
    if (!Number.isSafeInteger(defragThreshold) || defragThreshold < 0 ||
      !Number.isFinite(this.warningApplyDuration) || this.warningApplyDuration < 0) throw new EtcdServerError("INVALID_OPTIONS", "Invalid backend settings");
    this.storage = new RaftStorage(options.directory, options.identity, maxSnapshots, maxWals, options.walDir,
      options.unsafeNoFsync, options.memoryMlock, options.freelistType);
    try {
      const persisted = this.storage.load(this.state), { applied } = persisted;
      const size = this.storage.size();
      if (defragThreshold) {
        if (applied && size.total - size.used >= defragThreshold * 1024 * 1024) {
          this.persist(() => this.storage.defragmentSync());
          this.log("storage.bootstrap_defragmented", { before: size.total, after: this.storage.size().total });
        } else {
          this.log("storage.bootstrap_skipped", { "current-db-size-bytes": size.total,
            "current-db-size-in-use-bytes": size.used, "bootstrap-defrag-threshold-bytes": defragThreshold * 1024 * 1024 });
        }
      }
      this.initialized = Boolean(persisted.hard.term || persisted.entries.length || applied);
      this.hard = persisted.hard;
      this.durableTerm = this.hard.term;
      this.entries = persisted.entries;
      this.snap = persisted.snapshot;
      this.logBase = persisted.base.index;
      this.logBaseTerm = persisted.base.term;
      this.applied = applied?.index ?? 0;
      for (let i = 0; i < this.entries.length && this.entries[i]!.index <= this.applied; i++) {
        this.entries[i] = appliedEntry(this.entries[i]!);
      }
      this.config = copyConfig(applied?.configuration ?? this.storage.identity().genesis);
      this.joining = Boolean(options.joining && !applied);
      if (!this.joining && !applied && !this.entries.length && this.hard.term === 0 && this.hard.commitIndex === 0) {
        const members = [...this.config.members].sort((a, b) => BigInt(a.id) < BigInt(b.id) ? -1 : 1);
        this.entries = members.map((member, i) => ({ index: i + 1, term: 1, value: { kind: "noop" }, wire: bootstrapWire(member) }));
        this.hard = { term: 1, votedFor: null, commitIndex: members.length };
        this.persist(() => this.storage.replace(1, this.entries, this.hard));
        this.durableTerm = 1;
      }
      if (this.hard.commitIndex < this.applied || this.hard.commitIndex > this.lastIndex) {
        throw new Error("Invalid persisted commit index");
      }
      this.applyCommitted();
      if (this.initialized && options.forceNewCluster) this.forceStandalone();
      this.tokens.clear();
    } catch (error) {
      this.state.mvcc.stopCompaction();
      void this.storage.close();
      throw error;
    }
  }

  private forceStandalone(): void {
    const changes: Array<{ type: number; nodeId: string; context: Buffer; id: string }> = [];
    const self = this.config.members.find((member) => member.id === this.id);
    if (!self || self.learner) {
      if (this.config.removed?.includes(this.id)) throw new Error("The local member was removed from the cluster");
      const member = self ?? this.options.identity.genesis.members.find((entry) => entry.id === this.id);
      if (!member) throw new Error("The local member is missing from the cluster configuration");
      changes.push({ type: 0, nodeId: this.id, context: memberContext({ ...member, learner: false }, Boolean(self)), id: "0" });
    }
    for (const member of this.config.members) {
      if (member.id !== this.id) changes.push({ type: 1, nodeId: member.id, context: Buffer.alloc(0), id: "0" });
    }
    const from = this.hard.commitIndex + 1;
    const entries = changes.map((change, i) => decodeLogEntry({
      index: from + i, term: this.hard.term, type: 1, data: encodeConfChange(change),
    }));
    if (!entries.length && this.lastIndex >= from) {
      entries.push({ index: from, term: this.hard.term, value: { kind: "noop" }, wire: { type: 0, data: Buffer.alloc(0) } });
    }
    if (entries.length) {
      const hard = { ...this.hard, commitIndex: from + entries.length - 1 };
      this.persist(() => this.storage.replace(from, entries, hard));
      this.entries = [...this.entries.filter((entry) => entry.index < from), ...entries];
      this.hard = hard;
      this.applyCommitted();
    }
    this.joining = false;
  }

  get currentTerm(): number { return this.hard.term; }
  get leaderId(): string | null { return this.leader; }
  get isLeader(): boolean { return this.role === "leader"; }
  get isAvailable(): boolean { return !this.stopped && !this.fatal; }
  get isLearner(): boolean { return this.member(this.id)?.learner ?? false; }
  get electionTimeoutMs(): number { return this.electionMin; }
  get commitIndex(): number { return this.hard.commitIndex; }
  get appliedIndex(): number { return this.applied; }
  get currentRole(): Role { return this.role; }
  get configuration(): Configuration { return copyConfig(this.config); }
  get lastIndex(): number { return this.entries.at(-1)?.index ?? this.logBase; }
  get storageSecret(): Buffer { return this.storage.localSecret(); }
  debugStatus(): Record<string, unknown> {
    const hex = (id: string | null): string => id ? BigInt(id).toString(16) : "0";
    const progress: Record<string, unknown> = {};
    if (this.isLeader) for (const member of this.config.members) {
      const match = member.id === this.id ? this.lastIndex : this.matched.get(member.id) ?? 0;
      const next = member.id === this.id ? match + 1 : this.next.get(member.id) ?? this.lastIndex + 1;
      progress[hex(member.id)] = { match, next, state: match ? "StateReplicate" : "StateProbe" };
    }
    return { id: hex(this.id), term: this.hard.term, vote: hex(this.hard.votedFor), commit: this.commitIndex,
      lead: hex(this.leader), raftState: "State" + this.role[0]!.toUpperCase() + this.role.slice(1),
      applied: this.appliedIndex, progress, leadtransferee: "0" };
  }
  storageSize(): { total: number; used: number } { return this.storage.size(); }
  get diskMetrics(): { walFsync: Histogram; backendCommit: Histogram } {
    return { walFsync: this.storage.fsyncDuration, backendCommit: this.storage.commitDuration };
  }
  quotaSize(): number { return this.storage.size().total; }
  /** Rewrites the backend file without its free pages. Requests go on meanwhile. */
  defragment(): Promise<void> {
    return this.useBackend(async () => {
      await this.saveBackend();
      this.persist(await this.storage.defragment());
    });
  }
  hashBackend(): Promise<number> {
    return this.useBackend(async () => {
      await this.saveBackend();
      return this.storage.hash();
    });
  }
  /** Opens the backend file with everything that is applied now. The caller has to close the view. */
  openBackend(): Promise<OpenBackend> {
    return this.useBackend(async () => {
      if (!this.applied) throw new EtcdError(RpcCode.FailedPrecondition, "No committed state to snapshot");
      const position = { ...this.position(), clusterVersion: this.state.versions.cluster };
      await this.saveBackend();
      return { ...position, view: this.storage.view() };
    });
  }
  exportSnapshot(): Snapshot { return this.currentSnapshot(); }
  /** Calls the listener after new entries were applied, once for all that were applied together. */
  onApplied(listener: () => void): () => void {
    this.appliedListeners.add(listener);
    return () => { this.appliedListeners.delete(listener); };
  }
  onFatal(listener: (error: unknown) => void): () => void {
    this.fatalListeners.add(listener);
    return () => { this.fatalListeners.delete(listener); };
  }

  private failMember(error: unknown, event: string): void {
    if (this.fatal) return;
    this.fatal = true;
    this.role = "follower";
    this.leader = null;
    this.expiring.clear();
    if (this.electionTimer) clearTimeout(this.electionTimer);
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    if (this.expiryTimer) clearInterval(this.expiryTimer);
    if (this.versionTimer) clearInterval(this.versionTimer);
    if (this.downgradeTimer) clearInterval(this.downgradeTimer);
    if (this.peerProbeTimer) clearInterval(this.peerProbeTimer);
    if (this.backendTimer) clearTimeout(this.backendTimer);
    this.peerProbeController.abort();
    const reason = event.startsWith("storage.") ? storageFailure() : unavailable();
    for (const pending of [...this.pending.values(), ...this.pendingRequests.values()]) {
      clearTimeout(pending.timer);
      this.metrics.proposalsFailed++;
      pending.reject(reason);
    }
    this.pending.clear();
    this.pendingRequests.clear();
    this.rejectWaiters(reason);
    this.log(event, { error: error instanceof Error ? error.message : String(error) });
    for (const listener of [...this.fatalListeners]) listener(error);
  }

  private rejectWaiters(reason: Error): void {
    for (const waiter of this.appliedWaiters) { clearTimeout(waiter.timer); waiter.reject(reason); }
    this.appliedWaiters.clear();
  }

  private persist<T>(operation: () => T): T {
    if (this.fatal) throw unavailable();
    try { return operation(); }
    catch (error) {
      this.failMember(error, "storage.write_failed");
      throw storageFailure();
    }
  }

  // The WAL. Changes collect in memory, and one write saves all that arrived while the previous one ran.

  /** Resolves when everything that was collected so far is on the disk. */
  private synced(): Promise<void> {
    if (this.storage.mustSync) return this.scheduleFlush();
    return this.flushing ?? Promise.resolve();
  }

  private scheduleFlush(): Promise<void> {
    if (!this.nextFlush) {
      this.nextFlush = this.flush();
      void this.nextFlush.catch(() => {});
    }
    return this.nextFlush;
  }

  private async flush(): Promise<void> {
    if (this.flushing) await this.flushing; else await new Promise<void>((resolve) => setImmediate(resolve));
    this.nextFlush = undefined;
    this.available();
    const term = this.hard.term;
    try {
      this.flushing = this.storage.flush();
      try { await this.flushing; } finally { this.flushing = undefined; }
      this.durableTerm = Math.max(this.durableTerm, term);
      if (this.stopped || this.fatal) return;
      if (this.isLeader) {
        this.matched.set(this.id, this.storage.durableIndex);
        this.advanceCommit();
      }
      this.applyCommitted();
    } catch (error) {
      if (!this.fatal) this.failMember(error, "storage.write_failed");
      throw storageFailure();
    }
  }

  private scheduleReplication(): void {
    if (this.replicationScheduled) return;
    this.replicationScheduled = true;
    setImmediate(() => { this.replicationScheduled = false; this.replicateAll(); });
  }

  private entryAt(index: number): LogEntry | undefined {
    return this.entries[index - this.logBase - 1];
  }

  private termAt(index: number): number | undefined {
    if (index === this.logBase) return this.logBaseTerm;
    return this.entryAt(index)?.term;
  }

  private voters(): Member[] { return this.config.members.filter((m) => !m.learner); }
  private member(id: string): Member | undefined { return this.config.members.find((m) => m.id === id); }
  private canVote(): boolean { return !this.joining && Boolean(this.member(this.id) && !this.member(this.id)!.learner); }
  private quorum(ids: Set<string>): boolean { return this.voters().filter((m) => ids.has(m.id)).length > this.voters().length / 2; }

  start(): void {
    if (!this.isAvailable) throw new Error("Raft is unavailable");
    this.storage.startPurge((error) => this.log("storage.purge_failed", { error: String(error) }));
    this.resetElection();
    this.initialElectionDeadline = Date.now() + 5000;
    if (this.config.members.length === 1) this.advanceInitialElection(true);
    this.heartbeatTimer = setInterval(() => {
      if (!this.isLeader) return;
      const now = Date.now();
      if (now - this.leaderSince >= this.electionMax) {
        const active = new Set([this.id]);
        for (const [id, time] of this.lastAck) if (now - time < this.electionMax) active.add(id);
        if (!this.quorum(active)) {
          this.log("raft.quorum_lost", { term: this.hard.term });
          this.stepDown(this.hard.term);
          return;
        }
      }
      this.contactBusyMembers();
      this.replicateAll();
    }, this.heartbeatMs);
    this.scheduleCommit();
    this.expiryTimer = setInterval(() => {
      if (!this.isLeader || this.state.alarms().some((alarm) => alarm.alarm === "CORRUPT")) return;
      const now = BigInt(leaseNow());
      for (const lease of this.state.leases.due(now)) {
        if (this.expiring.has(lease.id)) continue;
        const term = this.hard.term;
        this.expiring.set(lease.id, term);
        try {
          void this.propose({ kind: "command", entry: { command: {
            kind: "leaseExpire", ...lease, now: now.toString(),
          } } }).then(() => {
            if (this.expiring.get(lease.id) === term) this.expiring.delete(lease.id);
          }, () => {
            // A timed-out proposal can still commit. Keep renewals blocked until leadership changes.
            if (!this.isLeader && this.expiring.get(lease.id) === term) this.expiring.delete(lease.id);
          });
        } catch {
          if (!this.isLeader && this.expiring.get(lease.id) === term) this.expiring.delete(lease.id);
        }
      }
      this.checkLeaseCheckpoints(Number(now));
    }, 250);
    this.versionTimer = setInterval(() => { void this.checkVersion(); }, 5000);
    const downgradeInterval = this.options.downgradeCheckTimeMs ?? 5000;
    if (downgradeInterval) {
      this.downgradeTimer = setInterval(() => { void this.checkDowngrade(); }, downgradeInterval);
      this.downgradeTimer.unref();
    }
    if (this.options.transport.probe) {
      this.probePeers();
      this.peerProbeTimer = setInterval(() => this.probePeers(), PEER_PROBE_INTERVAL_MS);
      this.peerProbeTimer.unref();
    }
    this.heartbeatTimer.unref();
    this.expiryTimer.unref();
    this.versionTimer.unref();
  }

  private probePeers(): void {
    const transport = this.options.transport;
    if (!transport.probe || this.stopped) return;
    for (const member of this.voters()) {
      if (member.id === this.id || this.peerProbes.has(member.id)) continue;
      const urls = member.peerUrls.join("\n");
      this.peerProbes.add(member.id);
      void transport.probe(member, this.peerProbeController.signal).then(() => {
        if (this.stopped || this.member(member.id)?.peerUrls.join("\n") !== urls) return;
        const now = Date.now(), previous = this.peerHealth.get(member.id);
        const continuous = previous?.urls === urls && now - previous.last < PEER_PROBE_INTERVAL_MS * 4;
        this.peerHealth.set(member.id, { since: continuous ? previous.since : now, last: now, urls });
        if (this.options.initialElectionTickAdvance !== false && now <= this.initialElectionDeadline && this.peerHealth.size > 1) {
          this.advanceInitialElection(false);
        }
      }).catch(() => {
        this.peerHealth.delete(member.id);
      }).finally(() => this.peerProbes.delete(member.id));
    }
  }

  private async checkVersion(): Promise<void> {
    if (!this.isLeader || this.checkingVersion || this.stopped) return;
    const term = this.hard.term, versions = this.state.versions;
    let target: string | undefined;
    if (versions.downgrade?.enabled) {
      const requested = versions.downgrade.targetVersion, current = versions.cluster;
      if (current === requested) return;
      const members = this.config.members.filter((member) => member.id !== this.id);
      if (members.length && !this.options.transport.memberVersion) return;
      this.checkingVersion = true;
      try {
        const peers = await Promise.all(members.map((member) => this.options.transport.memberVersion!(member)));
        const parsed = ["3.7.0", ...peers].map((version) => /^(\d+)\.(\d+)\.\d+(?:[-+].*)?$/.exec(version));
        const from = /^(\d+)\.(\d+)\.\d+$/.exec(current), to = /^(\d+)\.(\d+)\.0$/.exec(requested);
        if (!from || !to || parsed.some((version) => !version)) return;
        const minimum = parsed.map((version) => [Number(version![1]), Number(version![2])] as const)
          .sort(([a, b], [c, d]) => a - c || b - d)[0]!;
        if (Number(from[1]) !== Number(to[1]) || Number(from[2]) !== Number(to[2]) + 1 ||
          minimum[0] !== Number(to[1]) || minimum[1] !== Number(to[2]) + 1 ||
          versions.cluster !== current || !versions.downgrade?.enabled || versions.downgrade.targetVersion !== requested) return;
        target = requested;
      } catch { return; } finally { this.checkingVersion = false; }
    } else if (versions.cluster !== "3.7.0" && this.options.transport.memberVersion) {
      this.checkingVersion = true;
      try {
        const members = this.config.members.filter((member) => member.id !== this.id);
        const peers = await Promise.all(members.map((member) => this.options.transport.memberVersion!(member)));
        const parsed = ["3.7.0", ...peers].map((version) => /^(\d+)\.(\d+)\.\d+/.exec(version));
        if (parsed.some((version) => !version)) return;
        const minimum = parsed.map((version) => [Number(version![1]), Number(version![2])] as const)
          .sort(([a, b], [c, d]) => a - c || b - d)[0]!;
        const current = /^(\d+)\.(\d+)\./.exec(versions.cluster);
        if (!current || Number(current[1]) === minimum[0] && Number(current[2]) < minimum[1]) {
          target = `${minimum[0]}.${minimum[1]}.0`;
        }
      } catch { return; } finally { this.checkingVersion = false; }
    }
    if (!target || !this.isLeader || this.hard.term !== term) return;
    try { await this.propose({ kind: "command", entry: { command: { kind: "clusterVersion", version: target } } }); }
    catch { /* The next monitor pass retries after leadership changes. */ }
  }

  private async checkDowngrade(): Promise<void> {
    const downgrade = this.state.versions.downgrade;
    if (!this.isLeader || this.stopped || !downgrade?.enabled || !this.options.transport.memberVersion) return;
    const target = /^(\d+\.\d+)\./.exec(downgrade.targetVersion)?.[1];
    if (target !== "3.7") return;
    const term = this.hard.term;
    try {
      const peers = this.config.members.filter((member) => member.id !== this.id);
      const versions = await Promise.all(peers.map((member) => this.options.transport.memberVersion!(member)));
      if (versions.some((version) => /^(\d+\.\d+)\./.exec(version)?.[1] !== target) ||
        !this.isLeader || this.hard.term !== term || !this.state.versions.downgrade?.enabled) return;
      await this.propose({ kind: "command", entry: { command: { kind: "downgrade", enabled: false, version: "" } } });
    } catch { /* The next check retries if a peer is unavailable. */ }
  }

  private scheduleLeaseCheckpoint(id: string): void {
    if (!this.options.leaseCheckpoint || !this.isLeader || this.promotedTerm !== this.hard.term) return;
    const lease = this.state.leases.get(BigInt(id));
    if (!lease || BigInt(lease.checkpoint ?? lease.ttl) <= BigInt(Math.floor(this.leaseCheckpointInterval / 1000))) {
      this.leaseCheckpoints.delete(id);
      return;
    }
    this.leaseCheckpoints.set(id, leaseNow() + this.leaseCheckpointInterval);
  }

  private checkLeaseCheckpoints(now: number): void {
    if (!this.options.leaseCheckpoint || this.checkpointingLeases || this.promotedTerm !== this.hard.term) return;
    const checkpoints: Array<{ id: string; remaining: string }> = [];
    for (const [id, due] of this.leaseCheckpoints) {
      if (due > now) continue;
      this.leaseCheckpoints.delete(id);
      const lease = this.state.leases.get(BigInt(id));
      if (!lease) continue;
      const remaining = (BigInt(lease.deadline) - BigInt(now) + 999n) / 1000n;
      if (remaining > 0n && remaining < BigInt(lease.ttl)) checkpoints.push({ id, remaining: remaining.toString() });
      if (checkpoints.length === 1000) break;
    }
    if (!checkpoints.length) return;
    const term = this.hard.term;
    this.checkpointingLeases = true;
    void this.propose({ kind: "checkpoint", id: "0", checkpoints }).catch(() => {
      if (this.isLeader && this.hard.term === term) {
        for (const { id } of checkpoints) if (!this.leaseCheckpoints.has(id)) this.leaseCheckpoints.set(id, leaseNow() + 250);
      }
    }).finally(() => { this.checkpointingLeases = false; });
  }

  private async finishLeaseRenewal(id: string, now: bigint, ttl: string): Promise<string> {
    if (this.expiring.has(id)) return "0";
    if (ttl === "0" || !this.options.leaseCheckpoint || !this.state.leases.get(BigInt(id))?.checkpoint) return ttl;
    await this.propose({ kind: "checkpoint", id: "0", checkpoints: [{ id, remaining: "0" }] });
    if (this.expiring.has(id)) return "0";
    return this.state.leases.renew(BigInt(id), now).toString();
  }

  private runElection(): void {
    try { if (this.options.preVote === false) this.elect(); else this.preElect(); }
    catch (error) { if (!this.fatal) throw error; }
  }

  private resetElection(): void {
    this.electionEpoch++;
    if (this.electionTimer) clearTimeout(this.electionTimer);
    if (this.stopped || this.fatal || this.isLeader || !this.canVote()) return;
    const ms = this.electionMin + Math.floor(Math.random() * (this.electionMax - this.electionMin));
    this.electionDeadline = Date.now() + ms;
    this.electionTimer = setTimeout(() => this.runElection(), ms);
    this.electionTimer.unref();
  }

  private advanceInitialElection(single: boolean): void {
    if (this.initialElectionAdvanced || !this.electionTimer || this.isLeader || this.leader || this.stopped) return;
    this.initialElectionAdvanced = true;
    const advance = this.electionMin - 2 * this.heartbeatMs;
    // Without another voter there is nobody to wait for.
    const remaining = single ? 0 : Math.max(this.heartbeatMs, this.electionDeadline - Date.now() - advance);
    clearTimeout(this.electionTimer);
    this.electionDeadline = Date.now() + remaining;
    this.electionTimer = setTimeout(() => this.runElection(), remaining);
    this.electionTimer.unref();
  }

  private preElect(): void {
    if (this.stopped || this.fatal || !this.canVote()) return;
    this.role = "follower";
    this.leader = null;
    this.resetElection();
    const epoch = this.electionEpoch, term = this.hard.term, votes = new Set([this.id]);
    if (this.quorum(votes)) { this.elect(); return; }
    const request: VoteRequest = { term: term + 1, candidateId: this.id, lastIndex: this.lastIndex,
      lastTerm: this.termAt(this.lastIndex) ?? 0, preVote: true };
    for (const member of this.voters()) {
      if (member.id === this.id) continue;
      void this.options.transport.vote(member, request).then((response) => {
        if (this.electionEpoch !== epoch || this.hard.term !== term || this.stopped) return;
        if (!response.granted && response.term > term) { this.stepDown(response.term); return; }
        if (!response.granted) return;
        votes.add(member.id);
        if (this.quorum(votes)) this.elect();
      }).catch(() => {});
    }
  }

  private stepDown(term: number, leader: string | null = null): void {
    if (term < this.hard.term) return;
    if (term > this.hard.term) {
      this.hard.term = term;
      this.hard.votedFor = null;
      this.persist(() => this.storage.hardState(this.hard));
    }
    if (this.role !== "follower") {
      this.leaseCheckpoints.clear();
      this.expiring.clear();
      this.log("raft.follower", { term, leader });
      for (const pending of this.pending.values()) {
        clearTimeout(pending.timer);
        this.metrics.proposalsFailed++;
        pending.reject(new NotLeaderError(leader));
      }
      this.pending.clear();
    }
    this.role = "follower";
    this.leader = leader;
    this.observeLeader(leader);
    this.resetElection();
  }

  private observeLeader(leader: string | null): void {
    if (leader && leader !== this.lastLeaderSeen) {
      this.lastLeaderSeen = leader;
      this.metrics.leaderChanges++;
    }
  }

  private elect(transfer = false): void {
    if (this.stopped || this.fatal || !this.canVote()) return;
    this.role = "candidate";
    this.leader = null;
    this.hard.term++;
    this.hard.votedFor = this.id;
    this.persist(() => this.storage.hardState(this.hard));
    this.resetElection();
    const term = this.hard.term;
    this.log("raft.candidate", { term });
    // The vote for itself has to survive a crash before it counts.
    void this.synced().then(() => {
      if (this.role === "candidate" && this.hard.term === term && this.isAvailable) this.requestVotes(term, transfer);
    }).catch(() => {});
  }

  private requestVotes(term: number, transfer: boolean): void {
    const votes = new Set([this.id]);
    if (this.quorum(votes)) { this.becomeLeader(); return; }
    const request: VoteRequest = {
      term, candidateId: this.id, lastIndex: this.lastIndex, lastTerm: this.termAt(this.lastIndex) ?? 0,
      ...(transfer ? { transfer: true } : {}),
    };
    for (const member of this.voters()) {
      if (member.id === this.id) continue;
      void this.options.transport.vote(member, request).then((response) => {
        if (response.term > this.hard.term) { this.stepDown(response.term); return; }
        if (this.role !== "candidate" || this.hard.term !== term || !response.granted) return;
        votes.add(member.id);
        if (this.quorum(votes)) this.becomeLeader();
      }).catch(() => {});
    }
  }

  private becomeLeader(): void {
    if (this.role !== "candidate") return;
    this.role = "leader";
    this.leader = this.id;
    this.observeLeader(this.id);
    if (this.electionTimer) clearTimeout(this.electionTimer);
    this.next.clear();
    this.matched.clear();
    this.lastAck.clear();
    this.activeSince.clear();
    this.leaderSince = Date.now();
    this.log("raft.leader", { term: this.hard.term });
    this.appendLocal({ kind: "noop" });
    this.replicateAll();
    void this.checkVersion();
  }

  async receiveVote(request: VoteRequest): Promise<VoteResponse> {
    this.available();
    // Learners and joining members may need to vote before learning a promotion.
    if (!this.member(this.id) || !this.member(request.candidateId)) {
      return { term: this.hard.term, granted: false };
    }
    const leaderLease = this.isLeader || this.leader !== null && Date.now() - this.lastContact < this.electionMin;
    if (request.term > this.hard.term && leaderLease && !request.transfer) return { term: this.hard.term, granted: false };
    if (request.term > this.hard.term) this.stepDown(request.term);
    const lastTerm = this.termAt(this.lastIndex) ?? 0;
    const current = request.lastTerm > lastTerm || request.lastTerm === lastTerm && request.lastIndex >= this.lastIndex;
    const granted = request.term === this.hard.term && current &&
      (this.hard.votedFor === null || this.hard.votedFor === request.candidateId);
    if (granted) {
      this.hard.votedFor = request.candidateId;
      this.persist(() => this.storage.hardState(this.hard));
      this.resetElection();
    }
    const { term } = this.hard;
    await this.synced();
    return this.hard.term === term ? { term, granted } : { term: this.hard.term, granted: false };
  }

  receivePreVote(request: VoteRequest): VoteResponse {
    this.available();
    const lastTerm = this.termAt(this.lastIndex) ?? 0;
    const current = request.lastTerm > lastTerm || request.lastTerm === lastTerm && request.lastIndex >= this.lastIndex;
    const recentlyLed = this.isLeader || this.leader !== null && Date.now() - this.lastContact < this.electionMin;
    const granted = Boolean(this.member(this.id) && this.member(request.candidateId)) &&
      request.term > this.hard.term && current && !recentlyLed;
    return { term: granted ? request.term : this.hard.term, granted };
  }

  async receiveHeartbeat(term: number, leaderId: string, commit: number): Promise<number> {
    this.available();
    if (term < this.hard.term) return this.hard.term;
    this.lastContact = Date.now();
    this.stepDown(term, leaderId);
    const next = Math.max(this.hard.commitIndex, Math.min(commit, this.lastIndex));
    if (!this.joining && next > this.hard.commitIndex) {
      this.hard.commitIndex = next;
      this.persist(() => this.storage.hardState(this.hard));
      this.applyCommitted();
    }
    if (this.durableTerm < this.hard.term) await this.synced();
    return this.hard.term;
  }

  /** The reply tells the leader that the entries are safe here, so it waits for the disk. */
  async receiveAppend(request: AppendRequest): Promise<AppendResponse> {
    this.available();
    if (request.term < this.hard.term) return { term: this.hard.term, success: false, nextIndex: this.lastIndex + 1 };
    this.lastContact = Date.now();
    this.stepDown(request.term, request.leaderId);
    if (this.joining) {
      if (request.previousIndex !== 0 || request.previousTerm !== 0) {
        return { term: this.hard.term, success: false, nextIndex: 1, needSnapshot: true };
      }
      // A new member follows the existing log until its own configuration change is committed.
      this.config.members = this.config.members.filter((member) => member.id !== this.id);
      this.joining = false;
    }
    const previousTerm = this.termAt(request.previousIndex);
    if (previousTerm === undefined || previousTerm !== request.previousTerm) {
      let nextIndex = Math.min(request.previousIndex, this.lastIndex + 1);
      if (previousTerm !== undefined) {
        while (nextIndex > this.logBase + 1 && this.termAt(nextIndex - 1) === previousTerm) nextIndex--;
      }
      if (request.previousIndex < this.logBase) nextIndex = this.logBase + 1;
      return { term: this.hard.term, success: false, nextIndex: Math.max(1, nextIndex) };
    }
    let expected = request.previousIndex + 1;
    for (const entry of request.entries) {
      if (entry.index !== expected++ || entry.term < 1 || entry.term > request.term) {
        throw new EtcdError(RpcCode.InvalidArgument, "Invalid Raft entries");
      }
    }
    let first = 0;
    while (first < request.entries.length && this.termAt(request.entries[first]!.index) === request.entries[first]!.term) first++;
    const newCommit = Math.max(this.hard.commitIndex, Math.min(request.commitIndex, request.previousIndex + request.entries.length));
    if (first < request.entries.length) {
      const from = request.entries[first]!.index;
      if (from <= this.hard.commitIndex) throw new Error("Committed Raft log conflict");
      const suffix = request.entries.slice(first);
      const offset = from - this.logBase - 1;
      this.entries.splice(offset, this.entries.length - offset, ...suffix);
      this.hard.commitIndex = newCommit;
      this.persist(() => this.storage.append(from, suffix, this.hard));
    } else if (newCommit !== this.hard.commitIndex) {
      this.hard.commitIndex = newCommit;
      this.persist(() => this.storage.hardState(this.hard));
    }
    this.applyCommitted();
    const last = request.previousIndex + request.entries.length;
    if (this.storage.durableIndex < last || this.durableTerm < this.hard.term) await this.synced();
    if (this.hard.term !== request.term) return { term: this.hard.term, success: false, nextIndex: this.lastIndex + 1 };
    return { term: this.hard.term, success: true, nextIndex: last + 1 };
  }

  /** Whether a snapshot from the leader would bring this member forward. */
  needsSnapshot(term: number, index: number): boolean { return this.isAvailable && term >= this.hard.term && index > this.hard.commitIndex; }
  /** Where the transport puts the backend file of a snapshot before `receiveSnapshot()`. */
  stagedPath(index: number): string { return this.storage.stagedPath(index); }
  get syncFiles(): boolean { return !this.options.unsafeNoFsync; }

  async receiveSnapshot(request: ReceivedSnapshot): Promise<SnapshotResponse> {
    this.available();
    if (request.term < this.hard.term) return { term: this.hard.term, index: 0 };
    this.lastContact = Date.now();
    this.stepDown(request.term, request.leaderId);
    const { snapshot } = request, { index, term } = snapshot;
    if (index > this.hard.commitIndex) {
      if (snapshot.state) this.storage.stage(index, exportEtcdSnapshot(snapshot as Snapshot, 0, this.options.freelistType));
      const staged = this.storage.openStaged(index, request.membership);
      const { configuration } = staged;
      try { validateConfig(configuration); } catch (error) { staged.backend.close(); throw error; }
      const keep = this.termAt(index) === term;
      this.hard.commitIndex = index;
      this.persist(() => this.storage.install(staged, { index, term, configuration }, this.hard, keep));
      this.durableTerm = this.hard.term;
      this.entries = keep ? this.entries.slice(index - this.logBase) : [];
      this.snap = { index, term };
      this.logBase = index;
      this.logBaseTerm = term;
      this.config = copyConfig(configuration);
      staged.restore(this.state);
      this.applied = index;
      this.backendPending = 0;
      this.joining = false;
      this.log("raft.snapshot_received", { index, leaderId: request.leaderId });
      this.resetElection();
      this.notifyApplied();
    } else if (this.durableTerm < this.hard.term) await this.synced();
    return { term: this.hard.term, index };
  }

  receiveTimeoutNow(term: number, leaderId: string): void {
    this.available();
    if (term === this.hard.term && this.leader === leaderId && this.canVote()) this.elect(true);
  }

  private appendLocal(value: LogValue, body?: Buffer): Promise<ProposalResult> | undefined {
    const internalIdentity = this.state.auth.enabled ? { name: "root", revision: this.state.auth.revision } : undefined;
    const entry: LogEntry = { index: this.lastIndex + 1, term: this.hard.term, value,
      wire: encodeLogValue(value, this.config, internalIdentity, undefined, body) };
    this.persist(() => this.storage.append(entry.index, [entry], this.hard));
    this.entries.push(entry);
    let result: Promise<ProposalResult> | undefined;
    if (value.kind !== "noop") {
      result = new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          this.pending.delete(entry.index);
          this.metrics.proposalsFailed++;
          reject(new EtcdError(RpcCode.DeadlineExceeded, "etcdserver: request timed out"));
        }, this.timeout);
        timer.unref();
        this.pending.set(entry.index, { resolve, reject, timer });
      });
    }
    void this.scheduleFlush();
    this.scheduleReplication();
    return result;
  }

  receiveProposal(proposals: readonly RaftWireEntry[]): void {
    this.available();
    if (!this.isLeader || this.retiring) throw new NotLeaderError(this.leader);
    if (!proposals.length) return;
    const first = this.lastIndex + 1;
    let { reconfiguring } = this;
    const entries = proposals.map((proposal, i): LogEntry => {
      const index = first + i, { term } = this.hard, entry = decodeLogEntry({ ...proposal, index, term });
      if (!isReconfiguration(entry)) return entry;
      if (!reconfiguring) { reconfiguring = true; return entry; }
      // Like etcd, an empty entry takes the place of a second change. The member that asked for it gets a timeout.
      this.log("raft.reconfiguration_ignored", { index });
      return { index, term, value: { kind: "noop" }, wire: { type: 0, data: Buffer.alloc(0) } };
    });
    this.log("raft.proposal_received", { count: entries.length, index: first, kinds: entries.map((entry) => entry.value.kind) });
    this.persist(() => this.storage.append(first, entries, this.hard));
    for (const entry of entries) this.entries.push(entry);
    void this.scheduleFlush();
    this.scheduleReplication();
  }

  waitForRequest(id: string): Promise<ProposalResult> {
    this.available();
    if (this.pendingRequests.has(id)) throw new Error("Duplicate Raft request ID");
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pendingRequests.delete(id);
        this.metrics.proposalsFailed++;
        reject(new EtcdError(RpcCode.DeadlineExceeded, "etcdserver: request timed out"));
      }, this.timeout);
      timer.unref();
      this.pendingRequests.set(id, { resolve, reject, timer });
    });
  }

  cancelRequest(id: string, error: Error): void {
    const pending = this.pendingRequests.get(id);
    if (!pending) return;
    clearTimeout(pending.timer);
    this.pendingRequests.delete(id);
    pending.reject(error);
  }

  private propose(value: LogValue, body?: Buffer): Promise<ProposalResult> {
    this.available();
    if (!this.isLeader || this.retiring) return Promise.reject(new NotLeaderError(this.leader));
    return this.appendLocal(value, body)!;
  }

  private advanceCommit(): void {
    if (!this.isLeader) return;
    const matched = this.voters().map((member) => this.matched.get(member.id) ?? 0).sort((a, b) => b - a);
    const index = matched[Math.floor(matched.length / 2)] ?? 0;
    // Entries of earlier terms only commit together with one of this term.
    if (index <= this.hard.commitIndex || this.termAt(index) !== this.hard.term) return;
    this.hard.commitIndex = index;
    this.persist(() => this.storage.hardState(this.hard));
    this.applyCommitted();
    this.replicateAll();
  }

  private applyCommitted(): void {
    // Another majority can commit an entry before this member has it on its disk.
    const end = Math.min(this.hard.commitIndex, this.storage.durableIndex), replies: Array<{ run: () => void; reject: (error: Error) => void }> = [];
    if (this.applied >= end) return;
    let reconfigured = false;
    while (this.applied < end) {
      const entry = this.entryAt(this.applied + 1);
      if (!entry) throw new Error("Missing committed Raft entry");
      const previousRevision = this.state.mvcc.revision;
      const previousVersion = this.state.versions.cluster;
      const started = entry.value.kind === "command" ? performance.now() : undefined;
      let value: unknown;
      let error: Error | undefined;
      try {
        if (entry.value.kind === "command") {
          const command = entry.value.entry.command;
          value = this.state.apply(command.kind === "leaseGrant"
            ? { ...entry.value.entry, command: { ...command, now: String(leaseNow()) } }
            : entry.value.entry);
          if (command.kind === "leaseGrant") this.scheduleLeaseCheckpoint(command.id);
          // The compaction removes entries from the file after it has finished in memory.
          if (command.kind === "compact") void this.state.mvcc.waitCompaction().then(() => this.scheduleCommit(), () => {});
          if (command.kind === "leaseRevoke" || command.kind === "leaseExpire") {
            this.leaseCheckpoints.delete(command.id);
            this.expiring.delete(command.id);
          }
          if (command.kind === "auth") {
            if (command.command.kind === "disable") this.tokens.clear();
            if (command.command.kind === "userDelete" || command.command.kind === "userChangePassword") this.tokens.invalidateUser(command.command.name);
          }
        }
        else if (entry.value.kind === "authenticate") {
          // Authentication does not open a backend write transaction in etcd,
          // so its simple token uses the preceding consistent index.
          value = this.tokens.assign(entry.value.name, entry.value.prefix, entry.index - 1, this.state.auth);
        }
        else if (entry.value.kind === "noop" && this.isLeader && entry.term === this.hard.term && this.promotedTerm !== entry.term) {
          this.promotedTerm = entry.term;
          this.state.leases.promote(BigInt(leaseNow()), BigInt(this.electionMin));
          for (const id of this.state.leases.list()) this.scheduleLeaseCheckpoint(id);
        }
        else if (entry.value.kind === "confChange") {
          const config = applyConfChange(this.config, entry.value.change, this.maxLearners);
          validateConfig(config);
          this.installConfiguration(config);
          value = this.configuration;
        } else if (entry.value.kind === "announce") {
          const announcement = entry.value;
          const member = this.config.members.find((m) => m.id === announcement.memberId);
          if (member) { member.name = announcement.name; member.clientUrls = [...announcement.clientUrls]; }
        } else if (entry.value.kind === "checkpoint") {
          for (const checkpoint of entry.value.checkpoints) {
            this.state.leases.checkpoint(BigInt(checkpoint.id), BigInt(checkpoint.remaining));
            this.scheduleLeaseCheckpoint(checkpoint.id);
          }
        } else if (entry.value.kind === "configuration") {
          if (!entry.wire || entry.wire.type !== 1) throw new Error("Missing Raft configuration change");
          const config = applyConfChange(this.config, decodeConfChange(entry.wire.data), this.maxLearners);
          validateConfig(config);
          this.installConfiguration(config);
          value = this.configuration;
          reconfigured = true;
        }
      } catch (e) {
        if (e instanceof EtcdError) error = e;
        else if (e instanceof RangeError) error = new EtcdError(RpcCode.InvalidArgument, e.message);
        else {
          this.failMember(e, "raft.apply_failed");
          throw e;
        }
      }
      if (started !== undefined) {
        const elapsed = performance.now() - started;
        if (elapsed > this.warningApplyDuration) this.log("raft.apply_slow", {
          index: entry.index, durationMs: elapsed, kind: entry.value.kind,
        });
      }
      this.applied = entry.index;
      this.entries[entry.index - this.logBase - 1] = appliedEntry(entry);
      this.backendPending += this.state.mvcc.revision !== previousRevision ? Math.max(1, this.state.mvcc.lastCommitSize) : 1;
      if (!error && olderVersion(this.state.versions.cluster, previousVersion)) {
        // Older servers must start after the downgrade entry has been applied.
        this.takeSnapshot();
      }
      if (entry.requestId) this.log("raft.request_applied", { index: entry.index, requestId: entry.requestId, kind: entry.value.kind,
        ...(error ? { error: error.message } : {}) });
      const retirement = !error && (entry.value.kind === "configuration" || entry.value.kind === "confChange") &&
        this.isLeader && !this.canVote() ? this.retireLeader() : undefined;
      const resolve = (pending: { resolve: (result: ProposalResult) => void }) => {
        const result = { index: entry.index, value };
        if (retirement) void retirement.then(() => pending.resolve(result));
        else pending.resolve(result);
      };
      const pending = this.pending.get(entry.index);
      if (pending) {
        clearTimeout(pending.timer);
        this.pending.delete(entry.index);
        replies.push({ run: () => { if (error) pending.reject(error); else resolve(pending); }, reject: pending.reject });
      }
      if (entry.requestId) {
        const request = this.pendingRequests.get(entry.requestId);
        if (request) {
          clearTimeout(request.timer);
          this.pendingRequests.delete(entry.requestId);
          replies.push({ run: () => { if (error) request.reject(error); else resolve(request); }, reject: request.reject });
        }
      }
    }
    if (this.applied - (this.snap?.index ?? 0) > this.snapshotCount) this.takeSnapshot();
    const full = this.backendPending >= this.backendBatchLimit;
    const reply = () => { for (const { run } of replies) run(); };
    if (!this.running) {
      if (full || !this.storage.checkpointed) this.saveBackendSync();
      reply();
    } else if (full) {
      // A batch that reaches the limit is in the backend file before its requests are answered.
      this.commitBackend().then(reply, (error: Error) => { for (const { reject } of replies) reject(error); });
    } else {
      this.scheduleCommit();
      reply();
    }
    this.notifyApplied();
    // With fewer voters, what the others have confirmed so far may be enough for the next entries.
    if (reconfigured) this.advanceCommit();
  }

  private notifyApplied(): void {
    for (const waiter of this.appliedWaiters) {
      if (waiter.index > this.applied) continue;
      clearTimeout(waiter.timer);
      this.appliedWaiters.delete(waiter);
      waiter.resolve();
    }
    for (const listener of [...this.appliedListeners]) listener();
  }

  private async retireLeader(): Promise<void> {
    // Let the remaining voters learn the committed removal before stepping down.
    this.retiring = true;
    const term = this.hard.term, index = this.hard.commitIndex, deadline = Date.now() + this.timeout;
    const acknowledged = new Set<string>(), inFlight = new Set<string>();
    try {
      while (this.isLeader && this.hard.term === term && !this.stopped && Date.now() < deadline) {
        this.replicateAll();
        for (const member of this.voters()) {
          if ((this.matched.get(member.id) ?? 0) < index || acknowledged.has(member.id) || inFlight.has(member.id)) continue;
          inFlight.add(member.id);
          void this.options.transport.heartbeat(member, { term, leaderId: this.id, commitIndex: index })
            .then((responseTerm) => {
              if (responseTerm > this.hard.term) this.stepDown(responseTerm);
              else if (responseTerm === term) acknowledged.add(member.id);
            }).catch(() => {}).finally(() => inFlight.delete(member.id));
        }
        if (this.quorum(acknowledged)) return;
        await new Promise<void>((resolve) => setTimeout(resolve, 25));
      }
    } finally {
      if (this.isLeader && this.hard.term === term) this.stepDown(term);
      this.retiring = false;
    }
  }

  private currentSnapshot(): Snapshot {
    if (!this.applied) throw new EtcdError(RpcCode.FailedPrecondition, "No committed state to snapshot");
    return { index: this.applied, term: this.termAt(this.applied)!, configuration: this.configuration, state: this.state.snapshot() };
  }

  // The backend file. It may be behind the log, and a restart applies the missing entries again.

  private get running(): boolean { return this.heartbeatTimer !== undefined && !this.stopped; }

  private position(): SnapshotPosition {
    return { index: this.applied, term: this.termAt(this.applied)!, configuration: this.configuration, clusterVersion: this.state.versions.cluster };
  }

  private useBackend<T>(operation: () => Promise<T>): Promise<T> {
    this.backendOperations++;
    const result = this.backendQueue.then(() => { this.available(); return operation(); });
    this.backendQueue = result.then(() => {}, () => {}).then(() => { this.backendOperations--; });
    return result;
  }

  private async saveBackend(): Promise<void> {
    if (this.backendTimer) clearTimeout(this.backendTimer);
    this.backendTimer = undefined;
    this.backendPending = 0;
    if (!this.applied || !this.storage.stale(this.state, this.applied)) return;
    try { await this.storage.checkpoint(this.state, this.position()); }
    catch (error) {
      if (!this.fatal) this.failMember(error, "storage.checkpoint_failed");
      throw storageFailure();
    }
  }

  private saveBackendSync(): void {
    this.backendPending = 0;
    if (this.applied && this.storage.stale(this.state, this.applied)) {
      this.persist(() => this.storage.checkpointSync(this.state, this.position()));
    }
  }

  /** Saves everything that is applied now. Calls share a write that has not started. */
  private commitBackend(): Promise<void> {
    if (!this.nextCommit) {
      this.nextCommit = this.useBackend(() => { this.nextCommit = undefined; return this.saveBackend(); });
      void this.nextCommit.catch(() => { this.nextCommit = undefined; });
    }
    return this.nextCommit;
  }

  private scheduleCommit(): void {
    if (!this.running || this.fatal || this.backendTimer || !this.applied || !this.storage.stale(this.state, this.applied)) return;
    this.backendTimer = setTimeout(() => {
      this.backendTimer = undefined;
      void this.commitBackend().catch(() => {});
    }, this.backendBatchInterval);
    this.backendTimer.unref();
  }

  flushBackend(): Promise<void> { return this.commitBackend(); }

  /** Notes in the WAL that the backend has all entries up to now, and drops old entries from memory. */
  private takeSnapshot(): void {
    if (!this.applied || this.snap?.index === this.applied) return;
    const position = this.position(), { index, term } = position;
    const compactTo = Math.max(this.logBase, index - this.snapshotCatchupEntries);
    this.logBaseTerm = this.termAt(compactTo)!;
    this.entries = this.entries.slice(compactTo - this.logBase);
    this.logBase = compactTo;
    this.snap = { index, term };
    const saved = () => this.log("raft.snapshot_saved", { "snapshot-index": index });
    if (!this.running) {
      this.saveBackendSync();
      this.persist(() => this.storage.saveSnapshotSync(position));
      saved();
      return;
    }
    const task: Promise<void> = this.snapshotTask = (this.snapshotTask ?? Promise.resolve()).then(async () => {
      await this.commitBackend();
      await this.storage.saveSnapshot(position);
      await this.synced();
      saved();
    }).catch((error: unknown) => {
      if (!this.stopped && !this.fatal) this.failMember(error, "storage.snapshot_failed");
    }).finally(() => { if (this.snapshotTask === task) this.snapshotTask = undefined; });
  }

  private replicateAll(): void {
    if (!this.isLeader || this.stopped || this.fatal) return;
    for (const member of this.config.members) {
      if (member.id !== this.id && !this.replicating.has(member.id)) void this.replicate(member);
    }
  }

  /**
   * A snapshot or a write to a slow disk can take longer than an election. Heartbeats go on meanwhile, because the leader
   * would otherwise count the member as lost, step down, and start the same work again.
   */
  private contactBusyMembers(): void {
    const { term } = this.hard, now = Date.now();
    for (const member of this.config.members) {
      if (!this.replicating.has(member.id) || this.contacting.has(member.id) || now - (this.lastAck.get(member.id) ?? 0) < this.heartbeatMs) continue;
      this.contacting.add(member.id);
      const commitIndex = Math.min(this.hard.commitIndex, this.matched.get(member.id) ?? 0);
      void this.options.transport.heartbeat(member, { term, leaderId: this.id, commitIndex }).then((answered) => {
        if (answered > this.hard.term) this.stepDown(answered);
        else if (answered === term && this.isLeader && this.hard.term === term) this.recordAck(member);
      }).catch(() => {}).finally(() => { this.contacting.delete(member.id); });
    }
  }

  private async replicate(member: Member): Promise<void> {
    this.replicating.add(member.id);
    const term = this.hard.term;
    try {
      while (this.isLeader && this.hard.term === term && this.member(member.id)) {
        let next = this.next.get(member.id) ?? this.lastIndex + 1;
        this.next.set(member.id, next);
        if (next <= this.logBase) {
          const response = await this.options.transport.snapshot(member, { term, leaderId: this.id,
            open: () => this.openBackend(), full: () => this.currentSnapshot() }).catch((error: unknown) => {
            // Only the answer may be missing. The next append asks what the member has, and leads back here if it needs a snapshot.
            if (this.isLeader && this.hard.term === term) this.next.set(member.id, this.lastIndex + 1);
            throw error;
          });
          if (response.term > this.hard.term) { this.stepDown(response.term); return; }
          if (!this.isLeader || this.hard.term !== term || !response.index) return;
          this.log("raft.snapshot_sent", { index: response.index, memberId: member.id,
            "snapshot-index": response.index, "remote-peer-id": BigInt(member.id).toString(16) });
          this.recordAck(member);
          // The next append confirms the log position before it counts toward quorum.
          this.next.set(member.id, response.index + 1);
          continue;
        }
        const previousIndex = next - 1;
        const entries = this.entriesFrom(next);
        const commitIndex = this.hard.commitIndex;
        const response = await this.options.transport.append(member, {
          term, leaderId: this.id, previousIndex, previousTerm: this.termAt(previousIndex) ?? 0,
          entries, commitIndex,
        });
        if (response.term > this.hard.term) { this.stepDown(response.term); return; }
        if (!this.isLeader || this.hard.term !== term) return;
        if (response.needSnapshot) {
          // A new member accepts the log only from its start, and otherwise needs a snapshot.
          this.next.set(member.id, Math.max(1, this.logBase));
          continue;
        }
        if (!response.success) {
          const suggested = Math.max(1, Math.min(next - 1, response.nextIndex));
          if (suggested === next) return;
          this.next.set(member.id, suggested);
          continue;
        }
        const matched = previousIndex + entries.length;
        this.recordAck(member);
        this.matched.set(member.id, Math.max(this.matched.get(member.id) ?? 0, matched));
        next = matched + 1;
        this.next.set(member.id, next);
        this.advanceCommit();
        if (next > this.lastIndex && commitIndex >= this.hard.commitIndex) return;
      }
    } catch (error) {
      this.activeSince.delete(member.id);
      this.log("raft.peer_unavailable", { memberId: member.id, term,
        error: error instanceof Error ? error.message : String(error) });
    } finally { this.replicating.delete(member.id); }
  }

  private entriesFrom(index: number): LogEntry[] {
    const start = index - this.logBase - 1;
    let end = start, bytes = 0;
    while (end < this.entries.length && end - start < MAX_APPEND_ENTRIES && bytes < MAX_APPEND_BYTES) bytes += this.entries[end++]!.wire?.data.length ?? 0;
    return this.entries.slice(start, end);
  }

  private recordAck(member: Member): void {
    const current = this.member(member.id);
    if (!current || current.peerUrls.join("\n") !== member.peerUrls.join("\n")) return;
    const now = Date.now();
    if (!this.activeSince.has(member.id) || now - (this.lastAck.get(member.id) ?? 0) >= this.electionMax) {
      this.activeSince.set(member.id, now);
    }
    this.lastAck.set(member.id, now);
  }

  private installConfiguration(config: Configuration): void {
    for (const [id, health] of this.peerHealth) {
      const member = config.members.find((candidate) => candidate.id === id && !candidate.learner);
      if (!member || member.peerUrls.join("\n") !== health.urls) this.peerHealth.delete(id);
    }
    if (this.isLeader) {
      const previous = new Set(this.config.members.map((member) => member.id));
      const current = new Set(config.members.map((member) => member.id));
      const now = Date.now();
      // Give a newly added peer time to establish its first connection.
      for (const id of current) if (!previous.has(id)) this.lastAck.set(id, now);
      for (const id of previous) if (!current.has(id) || this.member(id)?.peerUrls.join("\n") !==
        config.members.find((member) => member.id === id)?.peerUrls.join("\n")) {
        this.lastAck.delete(id);
        this.activeSince.delete(id);
      }
    }
    this.config = config;
    if (this.peerProbeTimer) this.probePeers();
  }

  private checkReconfiguration(change: Extract<Operation, { kind: "membership" }>["change"]): void {
    if (!this.strictReconfigCheck) return;
    const voters = this.voters(), quorum = (count: number) => Math.floor(count / 2) + 1;
    const started = (members: Member[]) => members.filter((member) => member.name.length > 0).length;
    const enough = () => new EtcdError(RpcCode.Unknown, "etcdserver: re-configuration failed due to not enough started members");
    const unhealthy = () => new EtcdError(RpcCode.Unavailable, "etcdserver: unhealthy cluster");
    const now = Date.now(), probed = Boolean(this.options.transport.probe);
    const connectedSince = (id: string): number => {
      const acknowledged = now - (this.lastAck.get(id) ?? 0) < this.electionMax ? this.activeSince.get(id) ?? Infinity : Infinity;
      if (!probed) return acknowledged;
      const health = this.peerHealth.get(id);
      const checked = health && now - health.last < PEER_PROBE_INTERVAL_MS * 4 ? health.since : Infinity;
      if (checked === Infinity || this.isLeader && acknowledged === Infinity) return Infinity;
      return this.isLeader ? Math.min(checked, acknowledged) : checked;
    };
    const active = (id: string) => connectedSince(id) !== Infinity;
    const connected = (member: Member) => member.id === this.id || connectedSince(member.id) <= now - RECONFIG_HEALTH_INTERVAL_MS;
    if (change.kind === "add") {
      if (!change.member.learner && !(voters.length === 1 && started(voters) === 1) && started(voters) < quorum(voters.length + 1)) throw enough();
      if ((this.isLeader || probed) && voters.length > 1 && voters.filter(connected).length < quorum(voters.length + 1)) throw unhealthy();
    } else if (change.kind === "remove") {
      const member = this.member(change.id);
      if (member?.learner) return;
      const remaining = voters.filter((voter) => voter.id !== change.id);
      if (started(remaining) < quorum(remaining.length)) throw enough();
      if ((!this.isLeader && !probed) || change.id !== this.id && !active(change.id)) return;
      if (voters.filter(connected).length - 1 < quorum(voters.length - 1)) throw unhealthy();
    } else if (change.kind === "promote") {
      if (started(voters) + 1 < quorum(voters.length + 1)) throw enough();
    }
  }

  /**
   * Whether the log has a change of the members that is not applied here. Another one has to wait for it, because it would
   * be committed by the voters from before the first change.
   */
  private get reconfiguring(): boolean {
    for (let i = this.entries.length - 1; i >= 0 && this.entries[i]!.index > this.applied; i--) if (isReconfiguration(this.entries[i]!)) return true;
    return false;
  }

  private membership(operation: Extract<Operation, { kind: "membership" }>): LogValue {
    if (this.reconfiguring) {
      throw new EtcdError(RpcCode.FailedPrecondition, "etcdserver: reconfiguration in progress");
    }
    this.state.auth.requireAdmin(operation.identity);
    const change = operation.change;
    if (change.kind === "promote") {
      const member = this.member(change.id);
      if (!member) throw new EtcdError(RpcCode.NotFound, "etcdserver: member not found");
      if (this.isLeader && (this.matched.get(member.id) ?? 0) < this.lastIndex * 0.9) {
        throw new EtcdError(RpcCode.FailedPrecondition, "etcdserver: can only promote a learner member which is in sync with leader");
      }
    }
    this.checkReconfiguration(change);
    const value: LogValue = { kind: "configuration", change, ...(operation.identity ? { identity: operation.identity } : {}) };
    const wire = encodeLogValue(value, this.config, undefined, "0");
    validateConfig(applyConfChange(this.config, decodeConfChange(wire.data), this.maxLearners));
    return value;
  }

  async accept(operation: Operation, body?: Buffer): Promise<ProposalResult> {
    this.available();
    if (!this.isLeader || this.retiring) throw new NotLeaderError(this.leader);
    this.checkRequestLimit(operation);
    if (operation.kind === "apply") {
      if (operation.entry.command.kind === "barrier") {
        return { index: await this.readIndex(), value: { revision: this.state.mvcc.revision.toString() } };
      }
      if (operation.entry.command.kind === "leaseRenew") {
        const { id } = operation.entry.command;
        await this.prepareLeaseRenewal(id);
        if (this.expiring.has(id)) {
          if (this.state.auth.enabled) this.state.auth.requireIdentity(operation.entry.identity);
          this.state.authorizeLease(operation.entry.identity, BigInt(id), true);
          return { index: this.applied, value: "0" };
        }
        const now = leaseNow();
        const ttl = String(this.state.apply({ ...operation.entry, command: { ...operation.entry.command, now: String(now) } }));
        return { index: this.applied, value: await this.finishLeaseRenewal(id, BigInt(now), ttl) };
      }
      return this.propose({ kind: "command", entry: operation.entry }, body);
    }
    if (operation.kind === "membership") return this.propose(this.membership(operation));
    if (operation.kind === "authenticate") return this.propose({ kind: "authenticate", name: operation.name, prefix: operation.prefix, id: "0" });
    if (operation.kind === "leaseTtl") {
      await this.linearizeLocal();
      const ttl = this.state.leases.ttl(BigInt(operation.id), BigInt(leaseNow()));
      return { index: this.applied, value: { ttl: ttl.ttl.toString(), granted: ttl.granted.toString() } };
    }
    if (operation.kind === "transfer") {
      await this.transferLeadership(operation.target);
      return { index: this.applied, value: undefined };
    }
    const existing = this.member(operation.member.id);
    if (!existing) throw new EtcdError(RpcCode.NotFound, "etcdserver: member not found");
    return this.propose({ kind: "announce", id: "0", memberId: existing.id,
      name: operation.member.name, clientUrls: [...operation.member.clientUrls] });
  }

  prepareWireOperation(operation: Operation, id: string): NonNullable<LogEntry["wire"]> {
    let value: LogValue;
    if (operation.kind === "apply") value = { kind: "command", entry: operation.entry };
    else if (operation.kind === "membership") value = this.membership(operation);
    else if (operation.kind === "authenticate") value = { kind: "authenticate", name: operation.name, prefix: operation.prefix, id };
    else if (operation.kind === "transfer" || operation.kind === "leaseTtl") throw new Error("Operation uses the peer protocol");
    else {
      const member = this.member(operation.member.id);
      if (!member) throw new EtcdError(RpcCode.NotFound, "etcdserver: member not found");
      value = { kind: "announce", id: "0", memberId: member.id,
        name: operation.member.name, clientUrls: [...operation.member.clientUrls] };
    }
    return encodeLogValue(value, this.config, undefined, id);
  }

  async renewPeerLease(id: string): Promise<string> {
    if (!this.isLeader) throw new NotLeaderError(this.leader);
    await this.prepareLeaseRenewal(id);
    if (this.expiring.has(id)) return "0";
    const now = BigInt(leaseNow());
    const ttl = this.state.leases.renew(BigInt(id), now).toString();
    return this.finishLeaseRenewal(id, now, ttl);
  }

  private async prepareLeaseRenewal(id: string): Promise<void> {
    await this.readIndex();
    if (this.options.fastLeaseKeepAlive === false || !this.state.leases.exists(BigInt(id))) {
      await this.waitApplied(this.hard.commitIndex);
    }
    if (!this.isLeader) throw new NotLeaderError(this.leader);
  }

  private checkRequestLimit(operation: Operation): void {
    const command = operation.kind === "apply" ? operation.entry.command.kind : undefined;
    if (command === "barrier" || command === "leaseRenew" || operation.kind === "leaseTtl" || operation.kind === "transfer") return;
    if (exceedsRequestLimit(this.applied, this.hard.commitIndex, this.options.priorityRequest ?? false, command === "leaseRevoke")) {
      throw new EtcdError(RpcCode.ResourceExhausted, "etcdserver: too many requests");
    }
  }

  async execute(operation: Operation): Promise<ProposalResult> {
    this.available();
    this.checkRequestLimit(operation);
    let body: Buffer | undefined;
    if (operation.kind === "apply" && operation.entry.command.kind !== "barrier" && operation.entry.command.kind !== "leaseRenew") {
      const id = ((BigInt(this.id) & 0xffffn) << 48n) | ((BigInt(Date.now()) & 0xffffffffffn) << 8n) | 1n;
      body = encodeRequestBody(operation.entry);
      if (encodeRequestHeader(operation.entry, id.toString()).length + body.length > this.maxRequestBytes) {
        throw new EtcdError(RpcCode.InvalidArgument, "etcdserver: request is too large");
      }
    }
    const deadline = Date.now() + this.timeout;
    while (!this.leader && Date.now() < deadline && !this.stopped) {
      await new Promise<void>((resolve) => setTimeout(resolve, 25));
    }
    if (this.isLeader) return this.accept(operation, body);
    if (operation.kind === "membership" && this.options.transport.probe) {
      this.state.auth.requireAdmin(operation.identity);
      await this.linearizeLocal();
      if (this.isLeader) return this.accept(operation);
      this.checkReconfiguration(operation.change);
    }
    const member = this.leader ? this.member(this.leader) : undefined;
    if (!member) throw new NotLeaderError(this.leader);
    const result = await this.options.transport.forward(member, operation);
    await this.waitApplied(result.index);
    return result;
  }

  /** Waits until this member has everything that was committed before the call. Concurrent calls share the work. */
  linearizeLocal(): Promise<void> { return this.localReads.call(); }

  async readIndex(): Promise<number> {
    if (!this.isLeader) throw new NotLeaderError(this.leader);
    return this.readIndexes.call();
  }

  private async confirmRead(term: number): Promise<number> {
    // A leader first commits an entry from its own term, as required by Raft ReadIndex.
    if (this.termAt(this.hard.commitIndex) !== term) await this.waitApplied(this.lastIndex);
    if (!this.isLeader || this.hard.term !== term) throw new NotLeaderError(this.leader);
    const index = this.hard.commitIndex, votes = new Set([this.id]);
    if (this.quorum(votes)) return index;
    const peers = this.voters().filter((member) => member.id !== this.id);
    await new Promise<void>((resolve, reject) => {
      let pending = peers.length, finished = false;
      const finish = (error?: Error) => {
        if (finished) return;
        finished = true;
        clearTimeout(timer);
        if (error) reject(error); else resolve();
      };
      const timeoutError = () => new EtcdError(RpcCode.DeadlineExceeded, "etcdserver: request timed out");
      const timer = setTimeout(() => finish(timeoutError()), this.timeout);
      timer.unref();
      for (const peer of peers) {
        const commitIndex = Math.min(index, this.matched.get(peer.id) ?? 0);
        void this.options.transport.heartbeat(peer, { term, leaderId: this.id, commitIndex }).then((responseTerm) => {
          if (responseTerm > this.hard.term) this.stepDown(responseTerm);
          if (!this.isLeader || this.hard.term !== term) { finish(new NotLeaderError(this.leader)); return; }
          if (responseTerm === term) votes.add(peer.id);
          if (this.quorum(votes)) finish();
        }).catch(() => {}).finally(() => { if (--pending === 0 && !finished) finish(timeoutError()); });
      }
    });
    return index;
  }

  async waitApplied(index: number): Promise<void> {
    if (this.applied >= index) return;
    this.available();
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.appliedWaiters.delete(waiter);
        reject(new EtcdError(RpcCode.DeadlineExceeded, "etcdserver: request timed out"));
      }, this.timeout);
      const waiter: AppliedWaiter = { index, resolve, reject, timer };
      this.appliedWaiters.add(waiter);
    });
  }

  async transferLeadership(target: string): Promise<void> {
    const member = this.member(target);
    if (!member || member.learner) throw new EtcdError(RpcCode.FailedPrecondition, "etcdserver: bad leader transferee");
    if (this.leader === target) return;
    if (!this.isLeader) {
      const leader = this.leader ? this.member(this.leader) : undefined;
      if (!leader) throw new NotLeaderError(this.leader);
      await this.options.transport.forward(leader, { kind: "transfer", target });
      await this.waitForLeader(target);
      return;
    }
    if ((this.matched.get(target) ?? 0) < this.lastIndex) throw new EtcdError(RpcCode.FailedPrecondition, "Target member is not caught up");
    await this.options.transport.timeoutNow(member, this.hard.term, this.id);
    await this.waitForLeader(target);
  }

  async transferLeadershipOnShutdown(): Promise<void> {
    if (!this.isLeader || this.stopped || this.retiring) return;
    const now = Date.now();
    const target = this.voters().filter((member) => member.id !== this.id &&
      now - (this.lastAck.get(member.id) ?? 0) < this.electionMax && this.activeSince.has(member.id))
      .sort((a, b) => this.activeSince.get(a.id)! - this.activeSince.get(b.id)!)[0];
    if (!target) return;
    this.retiring = true;
    try {
      const deadline = Date.now() + this.timeout;
      this.replicateAll();
      while (this.isLeader && !this.stopped && (this.matched.get(target.id) ?? 0) < this.lastIndex && Date.now() < deadline) {
        await new Promise<void>((resolve) => setTimeout(resolve, 25));
      }
      if (this.isLeader && !this.stopped && (this.matched.get(target.id) ?? 0) >= this.lastIndex) {
        await this.transferLeadership(target.id);
      }
    } catch (error) {
      this.log("raft.shutdown_transfer_failed", { error: error instanceof Error ? error.message : String(error) });
    } finally { this.retiring = false; }
  }

  private async waitForLeader(target: string): Promise<void> {
    const deadline = Date.now() + this.timeout;
    while (this.leader !== target && !this.stopped && Date.now() < deadline) {
      await new Promise<void>((resolve) => setTimeout(resolve, 25));
    }
    if (this.leader !== target) throw new EtcdError(RpcCode.DeadlineExceeded, "etcdserver: leader transfer timed out");
  }

  private available(): void {
    if (this.stopped || this.fatal) throw unavailable();
  }

  /** Saves the state and closes the files. That is done at once, unless a write is still running. */
  close(): Promise<void> {
    if (!this.closed) {
      this.stop();
      const finish = () => { try { if (!this.fatal) this.saveBackendSync(); } finally { this.closed = this.storage.close(); } return this.closed; };
      if (!this.backendOperations && !this.snapshotTask) return finish();
      this.closed = Promise.resolve(this.snapshotTask).then(() => this.backendQueue).then(finish);
    }
    return this.closed;
  }

  private stop(): void {
    this.stopped = true;
    this.role = "follower";
    this.leader = null;
    if (this.electionTimer) clearTimeout(this.electionTimer);
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    if (this.expiryTimer) clearInterval(this.expiryTimer);
    if (this.versionTimer) clearInterval(this.versionTimer);
    if (this.downgradeTimer) clearInterval(this.downgradeTimer);
    if (this.peerProbeTimer) clearInterval(this.peerProbeTimer);
    this.peerProbeController.abort();
    this.state.mvcc.stopCompaction();
    this.tokens.clear();
    if (this.backendTimer) clearTimeout(this.backendTimer);
    for (const pending of this.pending.values()) {
      clearTimeout(pending.timer);
      pending.reject(new EtcdError(RpcCode.Unavailable, "etcdserver: member stopped"));
    }
    this.pending.clear();
    for (const pending of this.pendingRequests.values()) {
      clearTimeout(pending.timer);
      pending.reject(new EtcdError(RpcCode.Unavailable, "etcdserver: member stopped"));
    }
    this.pendingRequests.clear();
    this.rejectWaiters(new EtcdError(RpcCode.Unavailable, "etcdserver: member stopped"));
  }
}
