import { AuthStore, type AuthCommand, type AuthIdentity, type AuthSnapshot } from "./auth.js";
import { int64 } from "./bytes.js";
import { LeaseStore, type LeaseSnapshot } from "./leases.js";
import { MvccStore, type CompactionOptions, type MvccSnapshot } from "./mvcc.js";
import { EtcdError, RpcCode } from "./errors.js";
import { txnCost } from "./quota.js";
import type { DeleteRequest, PutRequest, RangeRequest, TxnRequest } from "./messages.js";

export type Command =
  | { kind: "range"; request: RangeRequest }
  | { kind: "put"; request: PutRequest }
  | { kind: "delete"; request: DeleteRequest }
  | { kind: "txn"; request: TxnRequest }
  | { kind: "compact"; revision: string }
  | { kind: "leaseGrant"; id: string; ttl: string; now: string }
  | { kind: "leaseRevoke"; id: string }
  | { kind: "leaseRenew"; id: string; now: string }
  | { kind: "leaseExpire"; id: string; deadline: string; now: string }
  | { kind: "auth"; command: AuthCommand }
  | { kind: "alarm"; action: "ACTIVATE" | "DEACTIVATE"; memberId: string; alarm: "NOSPACE" | "CORRUPT" }
  | { kind: "downgrade"; enabled: boolean; version: string }
  | { kind: "clusterVersion"; version: string }
  | { kind: "barrier" };

export interface Entry { command: Command; identity?: AuthIdentity }
export interface Alarm { memberId: string; alarm: "NOSPACE" | "CORRUPT" }
export interface VersionState {
  cluster: string; storage: string; downgrade?: { enabled: boolean; targetVersion: string };
}
export interface StateSnapshot { mvcc: MvccSnapshot; leases: LeaseSnapshot; auth: AuthSnapshot; alarms: Alarm[]; versions?: VersionState }
export class EtcdState {
  readonly auth: AuthStore;
  readonly leases: LeaseStore;
  readonly mvcc: MvccStore;
  versions: VersionState = { cluster: "", storage: "3.7.0" };
  private activeAlarms: Alarm[] = [];
  alarms(): Alarm[] { return this.activeAlarms.map((a) => ({ ...a })); }

  constructor(maxTxnOps = 128, bcryptCost = 10, minLeaseTtl = 2n, sharedBuffer = true, compaction: CompactionOptions = {}) {
    this.auth = new AuthStore(bcryptCost);
    this.leases = new LeaseStore((id) => this.mvcc.deleteLease(id), minLeaseTtl);
    this.mvcc = new MvccStore((id) => this.leases.exists(id), maxTxnOps, sharedBuffer, compaction);
  }

  authorizeLease(identity: AuthIdentity | undefined, id: bigint, write: boolean): void {
    if (id === 0n) return;
    this.authorizeLeaseKeys(identity, write, id);
  }

  authorizeLeases(identity?: AuthIdentity): void {
    this.authorizeLeaseKeys(identity, false);
  }

  private authorizeLeaseKeys(identity: AuthIdentity | undefined, write: boolean, id?: bigint): void {
    if (!this.auth.enabled) return;
    const all = this.mvcc.range({ key: Buffer.from([0]), range_end: Buffer.from([0]) });
    for (const kv of all.kvs) {
      const lease = int64(kv.lease);
      if (lease !== 0n && (id === undefined || lease === id)) this.auth.requireRange(identity, kv.key, undefined, write);
    }
  }

  private authorizeTxn(request: TxnRequest, identity?: AuthIdentity): void {
    for (const cmp of request.compare ?? []) this.auth.requireRange(identity, cmp.key, cmp.range_end, false);
    for (const op of [...request.success ?? [], ...request.failure ?? []]) {
      if (op.request_range) this.auth.requireRange(identity, op.request_range.key, op.request_range.range_end, false);
      if (op.request_put) this.authorizePut(op.request_put, identity);
      if (op.request_delete_range) this.authorizeDelete(op.request_delete_range, identity);
      if (op.request_txn) this.authorizeTxn(op.request_txn, identity);
    }
  }

  private authorizePut(request: PutRequest, identity?: AuthIdentity): void {
    this.auth.requireRange(identity, request.key, undefined, true);
    if (request.prev_kv) this.auth.requireRange(identity, request.key, undefined, false);
    this.authorizeLease(identity, int64(request.lease), true);
  }

  private authorizeDelete(request: DeleteRequest, identity?: AuthIdentity): void {
    this.auth.requireRange(identity, request.key, request.range_end, true);
    if (request.prev_kv) this.auth.requireRange(identity, request.key, request.range_end, false);
  }

  apply({ command, identity }: Entry): unknown {
    if (this.auth.enabled && !["leaseExpire", "barrier", "downgrade", "clusterVersion"].includes(command.kind)) this.auth.requireIdentity(identity);
    if (this.activeAlarms.some((a) => a.alarm === "CORRUPT") && !["alarm", "auth", "barrier"].includes(command.kind)) {
      throw new EtcdError(RpcCode.FailedPrecondition, "etcdserver: corrupt cluster");
    }
    const growsStore = command.kind === "put" || command.kind === "leaseGrant" ||
      command.kind === "txn" && txnCost(command.request) > 0;
    if (growsStore && this.activeAlarms.some((a) => a.alarm === "NOSPACE")) {
      throw new EtcdError(RpcCode.ResourceExhausted, "etcdserver: mvcc: database space exceeded");
    }
    switch (command.kind) {
      case "range":
        this.auth.requireRange(identity, command.request.key, command.request.range_end, false);
        return this.mvcc.range(command.request);
      case "put":
        this.authorizePut(command.request, identity);
        return this.mvcc.put(command.request);
      case "delete":
        this.authorizeDelete(command.request, identity);
        return this.mvcc.delete(command.request);
      case "txn":
        this.authorizeTxn(command.request, identity);
        return this.mvcc.txn(command.request);
      case "compact":
        this.auth.requireAdmin(identity);
        return this.mvcc.compact(int64(command.revision));
      case "leaseGrant": return this.leases.grant(int64(command.id), int64(command.ttl), BigInt(command.now));
      case "leaseRevoke":
        this.authorizeLease(identity, int64(command.id), true);
        return this.leases.revoke(int64(command.id));
      case "leaseRenew":
        this.authorizeLease(identity, int64(command.id), true);
        return this.leases.renew(int64(command.id), BigInt(command.now)).toString();
      case "leaseExpire": return this.leases.expire(int64(command.id), command.deadline, BigInt(command.now));
      case "downgrade":
        this.versions.downgrade = { enabled: command.enabled, targetVersion: command.enabled ? command.version : "" };
        return;
      case "clusterVersion":
        this.versions.cluster = command.version;
        this.versions.storage = command.version;
        return;
      case "auth":
        if (command.command.kind !== "userChangePassword" || command.command.name !== identity?.name) {
          this.auth.requireAdmin(identity);
        }
        return this.auth.apply(command.command);
      case "alarm":
        this.auth.requireAdmin(identity);
        if (command.action === "ACTIVATE") {
          if (!this.activeAlarms.some((a) => a.memberId === command.memberId && a.alarm === command.alarm)) {
            this.activeAlarms.push({ memberId: command.memberId, alarm: command.alarm });
          }
        } else {
          this.activeAlarms = this.activeAlarms.filter((a) =>
            a.alarm !== command.alarm || command.memberId !== "0" && a.memberId !== command.memberId);
        }
        return this.alarms();
      case "barrier": return { revision: this.mvcc.revision.toString() };
    }
  }

  snapshot(): StateSnapshot {
    return { mvcc: this.mvcc.snapshot(), leases: this.leases.snapshot(), auth: this.auth.snapshot(), alarms: this.alarms(),
      versions: { ...this.versions, ...(this.versions.downgrade ? { downgrade: { ...this.versions.downgrade } } : {}) } };
  }
  restore(snapshot: StateSnapshot): void {
    this.mvcc.restore(snapshot.mvcc);
    this.leases.restore(snapshot.leases);
    this.auth.restore(snapshot.auth);
    this.activeAlarms = (snapshot.alarms ?? []).map((a) => ({ ...a }));
    this.versions = snapshot.versions ? { ...snapshot.versions, ...(snapshot.versions.downgrade ? { downgrade: { ...snapshot.versions.downgrade } } : {}) }
      : { cluster: "", storage: "3.7.0" };
  }
}

export function encode(value: unknown): Buffer {
  return Buffer.from(JSON.stringify(value, function (key, value: unknown) {
    const original: unknown = this[key];
    if (original instanceof Uint8Array) return { $bytes: Buffer.from(original).toString("base64") };
    return value;
  }));
}

export function decode<T>(data: Uint8Array): T {
  return JSON.parse(Buffer.from(data).toString("utf8"), (_key, value: unknown) => {
    if (typeof value === "object" && value !== null && Object.keys(value).length === 1 &&
      "$bytes" in value && typeof value.$bytes === "string") return Buffer.from(value.$bytes, "base64");
    return value;
  }) as T;
}
