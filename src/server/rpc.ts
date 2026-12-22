import { createHash } from "node:crypto";
import { passwordHash, type AuthCommand, type AuthIdentity } from "../core/auth.js";
import { int64 } from "../core/bytes.js";
import { EtcdError, RpcCode } from "../core/errors.js";
import type { DeleteRequest, PutRequest, RangeRequest, TxnRequest } from "../core/messages.js";
import { validatePut, validateRange, validateTxn } from "../core/mvcc.js";
import { LEASE_GRANT_COST, putCost, txnCost } from "../core/quota.js";
import type { Command } from "../core/state.js";
import { memberId } from "../raft/identity.js";
import { NotLeaderError, type Raft } from "../raft/node.js";
import { peerUrl } from "../raft/peer.js";
import { unixAddress } from "../protocol/address.js";
import type { Configuration, Member, MembershipChange } from "../raft/types.js";
import type { ServiceName } from "../protocol/schema.js";
import { Coordination, type LeaderKey } from "./coordination.js";
import { hashBackend } from "../storage/hash.js";
import { exportEtcdSnapshot } from "../storage/export.js";
import { ServerMetrics } from "./metrics.js";
import type { ServerTracing } from "./tracing.js";

// Protobuf objects have optional fields and retain their wire names.
export type Wire = Record<string, any>;
export interface RpcContext { token?: string; certificateName?: string; signal?: AbortSignal; requireLeader?: boolean }
export const ETCD_VERSION = "3.7.0";

function invalid(message: string): never { throw new EtcdError(RpcCode.InvalidArgument, "etcdserver: " + message); }
function buffer(value: unknown): Buffer {
  if (value === undefined || value === null) return Buffer.alloc(0);
  if (!(value instanceof Uint8Array)) return invalid("invalid bytes");
  return Buffer.from(value);
}
function uint(value: unknown): string {
  let n: bigint;
  try { n = BigInt(value as string | number | bigint ?? 0); } catch { return invalid("invalid integer"); }
  if (n < 0n || n >= 1n << 64n) return invalid("invalid integer");
  return n.toString();
}
function enumeration(value: unknown, names: readonly string[]): string {
  if (value === undefined || value === null) return names[0]!;
  const name = typeof value === "number" ? names[value] : String(value);
  if (!name || !names.includes(name)) return invalid("invalid enum value");
  return name;
}
function rangeRequest(r: Wire): RangeRequest { return { ...r, key: buffer(r.key), ...(r.range_end === undefined ? {} : { range_end: buffer(r.range_end) }) }; }
function putRequest(r: Wire): PutRequest { return { ...r, key: buffer(r.key), value: buffer(r.value) }; }
function deleteRequest(r: Wire): DeleteRequest { return { ...r, key: buffer(r.key), ...(r.range_end === undefined ? {} : { range_end: buffer(r.range_end) }) }; }
function txnRequest(r: Wire, depth = 0): TxnRequest {
  if (depth > 128) return invalid("too many operations in txn request");
  const operations = (ops: Wire[] = []) => ops.map((op) => ({
    ...(op.request_range ? { request_range: rangeRequest(op.request_range) } : {}),
    ...(op.request_put ? { request_put: putRequest(op.request_put) } : {}),
    ...(op.request_delete_range ? { request_delete_range: deleteRequest(op.request_delete_range) } : {}),
    ...(op.request_txn ? { request_txn: txnRequest(op.request_txn, depth + 1) } : {}),
  }));
  return {
    compare: (r.compare ?? []).map((c: Wire) => ({
      ...c, key: buffer(c.key), ...(c.range_end === undefined ? {} : { range_end: buffer(c.range_end) }),
      ...(c.value === undefined ? {} : { value: buffer(c.value) }),
    })),
    success: operations(r.success), failure: operations(r.failure),
  };
}
function memberWire(m: Member): Wire {
  return { ID: m.id, name: m.name, peerURLs: m.peerUrls, clientURLs: m.clientUrls, isLearner: m.learner };
}
function membersWire(config: Configuration): Wire[] { return config.members.map(memberWire); }
function urls(value: unknown): string[] {
  if (!Array.isArray(value) || !value.length) return invalid("given member URLs are invalid");
  try {
    return value.map((v) => {
      const address = String(v).trim();
      if (!unixAddress(address) && !/^https?:\/\/(?:\[[^\]]+\]|[^/:?#]+):\d+$/i.test(address)) throw new Error("Invalid URL");
      peerUrl(address);
      return address;
    }).sort();
  } catch { return invalid("given member URLs are invalid"); }
}
export class RpcRouter {
  readonly coordination: Coordination;
  readonly metrics: ServerMetrics;
  private defragmenting = 0;
  private readonly healthListeners = new Set<(serving: boolean) => void>();

  constructor(readonly raft: Raft, private readonly stopHealthOnDefrag = false, readonly gatewayEnabled = true,
    private readonly warningUnaryRequestDurationMs = 300,
    private readonly log: (event: string, fields: Record<string, unknown>) => void = () => {}, extensiveMetrics = false,
    readonly tracing?: ServerTracing) {
    if (!Number.isFinite(warningUnaryRequestDurationMs) || warningUnaryRequestDurationMs < 0) {
      throw new Error("Invalid unary request warning duration");
    }
    this.metrics = new ServerMetrics(extensiveMetrics);
    this.coordination = new Coordination(raft, (cost) => this.checkQuota(cost));
    raft.onFatal(() => this.notifyHealth());
  }

  observeUnary(service: string, method: string, started: number): void {
    const durationMs = performance.now() - started;
    if (durationMs > this.warningUnaryRequestDurationMs) {
      this.log("grpc.request_slow", { service, method, durationMs });
    }
  }

  get serving(): boolean { return this.raft.isAvailable && (!this.stopHealthOnDefrag || this.defragmenting === 0); }

  onHealthChange(listener: (serving: boolean) => void): () => void {
    this.healthListeners.add(listener);
    return () => { this.healthListeners.delete(listener); };
  }

  private notifyHealth(): void {
    for (const listener of this.healthListeners) listener(this.serving);
  }

  private async defragment(): Promise<void> {
    this.defragmenting++;
    if (this.stopHealthOnDefrag && this.defragmenting === 1) this.notifyHealth();
    try {
      if (this.stopHealthOnDefrag) await new Promise<void>((resolve) => setImmediate(resolve));
      this.raft.defragment();
    } finally {
      this.defragmenting--;
      if (this.stopHealthOnDefrag && this.defragmenting === 0) this.notifyHealth();
    }
  }

  checkRequest(service: string, name: string, request: Wire, context: RpcContext, streaming = false): void {
    if (!this.raft.isAvailable && service !== "Health") {
      throw new EtcdError(RpcCode.Unavailable, "etcdserver: member is unavailable");
    }
    if (this.raft.isLearner) {
      const supported = streaming ? service === "Maintenance" && name === "Snapshot"
        : service === "Maintenance" && name === "Status" || service === "KV" && name === "Range" && request.serializable;
      if (!supported) throw new EtcdError(RpcCode.FailedPrecondition, "etcdserver: rpc not supported for learner");
    }
    if (context.requireLeader && !this.raft.leaderId) throw new EtcdError(RpcCode.Unavailable, "etcdserver: no leader");
  }

  header(revision = this.raft.state.mvcc.revision.toString()): Wire {
    return { cluster_id: this.raft.clusterId, member_id: this.raft.id, revision, raft_term: String(this.raft.currentTerm) };
  }

  private decorate(value: unknown): Wire {
    const response = (value ?? {}) as Wire;
    response.header = { ...this.header(response.header?.revision), ...response.header };
    return response;
  }

  identity(context: RpcContext): AuthIdentity | undefined {
    const auth = this.raft.state.auth;
    if (!auth.enabled) return undefined;
    if (context.token) {
      const identity = this.raft.tokens.verify(context.token.replace(/^Bearer\s+/i, ""), auth.revision);
      auth.requireIdentity(identity);
      return identity;
    }
    if (context.certificateName) {
      const identity = { name: context.certificateName, revision: auth.revision };
      auth.requireIdentity(identity);
      return identity;
    }
    throw new EtcdError(RpcCode.InvalidArgument, "etcdserver: user name is empty");
  }

  async authorize(context: RpcContext): Promise<AuthIdentity | undefined> {
    if (this.raft.state.auth.enabled && context.token) {
      const index = this.raft.tokens.index(context.token.replace(/^Bearer\s+/i, ""));
      if (index !== undefined && index + 1 > this.raft.appliedIndex) await this.raft.waitApplied(index + 1);
    }
    return this.identity(context);
  }

  private async apply(command: Command, identity?: AuthIdentity): Promise<unknown> {
    return (await this.raft.execute({ kind: "apply", entry: { command, ...(identity ? { identity } : {}) } })).value;
  }

  private admin(identity?: AuthIdentity): void { this.raft.state.auth.requireAdmin(identity); }

  private async checkQuota(cost: number): Promise<void> {
    const quota = this.raft.quotaBackendBytes;
    if (cost === 0 || quota < 0 || this.raft.quotaSize() + cost < quota) return;
    const auth = this.raft.state.auth;
    try {
      await this.apply({ kind: "alarm", action: "ACTIVATE", memberId: this.raft.id, alarm: "NOSPACE" },
        auth.enabled ? { name: "root", revision: auth.revision } : undefined);
    } catch { /* The request still reports the quota error if the alarm cannot be committed. */ }
    throw new EtcdError(RpcCode.ResourceExhausted, "etcdserver: mvcc: database space exceeded");
  }

  async keepAlive(id: string, context: RpcContext): Promise<Wire> {
    this.checkRequest("Lease", "LeaseKeepAlive", {}, context, true);
    const identity = await this.authorize(context);
    this.raft.state.authorizeLease(identity, int64(id), true);
    const { value: ttl } = await this.raft.execute({ kind: "apply", entry: {
      command: { kind: "leaseRenew", id, now: Date.now().toString() }, ...(identity ? { identity } : {}),
    }, ...(context.token ? { token: context.token.replace(/^Bearer\s+/i, "") } : {}) });
    return { header: this.header(), ID: id, TTL: ttl };
  }

  unary(service: ServiceName, name: string, r: Wire, context: RpcContext = {}): Promise<Wire> {
    const action = () => this.unaryRequest(service, name, r, context);
    return this.tracing ? this.tracing.operation(service, name, r, action) : action();
  }

  private async unaryRequest(service: ServiceName, name: string, r: Wire, context: RpcContext): Promise<Wire> {
    this.checkRequest(service, name, r, context);
    if (service === "Auth" && name === "Authenticate") {
      while (true) {
        await this.raft.linearizeLocal();
        const identity = await this.raft.state.auth.authenticate(String(r.name ?? ""), String(r.password ?? ""));
        const result = await this.raft.execute({ kind: "authenticate", name: identity.name, prefix: this.raft.tokens.prefix() });
        if (identity.revision === this.raft.state.auth.revision) return this.decorate({ token: result.value });
      }
    }
    if (service === "Auth" && name === "AuthStatus") {
      await this.raft.linearizeLocal();
      return this.decorate({ enabled: this.raft.state.auth.enabled, authRevision: this.raft.state.auth.revision });
    }
    const identity = await this.authorize(context);
    switch (service) {
      case "KV": {
        let command: Command;
        switch (name) {
          case "Range": {
            const request = rangeRequest(r);
            validateRange(request);
            if (!r.serializable) await this.raft.linearizeLocal();
            return this.decorate(this.raft.state.apply({
              command: { kind: "range", request }, ...(identity ? { identity } : {}),
            }));
          }
          case "Put": {
            const request = putRequest(r);
            validatePut(request);
            await this.checkQuota(putCost(request));
            command = { kind: "put", request };
            break;
          }
          case "DeleteRange": {
            const request = deleteRequest(r);
            if (!request.key.length) return invalid("key is not provided");
            command = { kind: "delete", request };
            break;
          }
          case "Txn": {
            const request = txnRequest(r);
            validateTxn(request, this.raft.state.mvcc.maxTxnOps);
            await this.checkQuota(txnCost(request));
            const operations = [...request.success ?? [], ...request.failure ?? []];
            if (operations.every((op) => op.request_range)) {
              if (!operations.every((op) => op.request_range?.serializable)) await this.raft.linearizeLocal();
              return this.decorate(this.raft.state.apply({ command: { kind: "txn", request }, ...(identity ? { identity } : {}) }));
            }
            command = { kind: "txn", request };
            break;
          }
          case "Compact": command = { kind: "compact", revision: int64(r.revision).toString() }; break;
          default: return invalid("unknown KV method");
        }
        let value: unknown;
        try { value = await this.apply(command, identity); }
        catch (error) {
          if (name === "Compact" && r.physical && error instanceof EtcdError &&
            error.code === RpcCode.OutOfRange && error.message.includes("required revision has been compacted")) {
            await this.raft.state.mvcc.waitCompaction();
            this.raft.flushBackend();
          }
          throw error;
        }
        if (name === "Compact" && r.physical) {
          await this.raft.state.mvcc.waitCompaction(int64(r.revision));
          this.raft.flushBackend();
        }
        return this.decorate(name === "Compact" ? { header: value } : value);
      }
      case "Lease": {
        switch (name) {
          case "LeaseGrant": {
            await this.checkQuota(LEASE_GRANT_COST);
            const requested = int64(r.ID), id = requested || this.raft.state.leases.newId();
            const record = await this.apply({ kind: "leaseGrant", id: id.toString(), ttl: int64(r.TTL).toString(), now: Date.now().toString() }, identity) as { id: string; ttl: string };
            return this.decorate({ ID: record.id, TTL: record.ttl });
          }
          case "LeaseRevoke":
            await this.apply({ kind: "leaseRevoke", id: int64(r.ID).toString() }, identity);
            return this.decorate({});
          case "LeaseTimeToLive": {
            await this.raft.linearizeLocal();
            const id = int64(r.ID);
            if (r.keys) this.raft.state.authorizeLease(identity, id, false);
            const ttl = (await this.raft.execute({ kind: "leaseTtl", id: id.toString() })).value as { ttl: string; granted: string };
            const keys = r.keys ? this.raft.state.mvcc.range({ key: Buffer.from([0]), range_end: Buffer.from([0]) }).kvs
              .filter((kv) => int64(kv.lease) === id).map((kv) => {
                this.raft.state.auth.requireRange(identity, kv.key, undefined, false);
                return kv.key;
              }) : [];
            return this.decorate({ ID: id.toString(), TTL: ttl.ttl, grantedTTL: ttl.granted, keys });
          }
          case "LeaseLeases":
            this.raft.state.authorizeLeases(identity);
            return this.decorate({ leases: this.raft.state.leases.list().map((ID) => ({ ID })) });
          default: return invalid("unknown lease method");
        }
      }
      case "Auth": return this.auth(name, r, identity);
      case "Cluster": return this.cluster(name, r, identity, context.token);
      case "Maintenance": return this.maintenance(name, r, identity);
      case "Lock":
      case "Election":
        try { return await this.coordinationRequest(service, name, r, identity, context.signal); }
        catch (error) {
          if (error instanceof EtcdError && error.code !== RpcCode.Unknown) throw new EtcdError(RpcCode.Unknown, error.message);
          throw error;
        }
      default: return invalid("expected a unary method");
    }
  }

  private async coordinationRequest(service: "Lock" | "Election", name: string, r: Wire,
    identity?: AuthIdentity, signal?: AbortSignal): Promise<Wire> {
    switch (service) {
      case "Lock":
        if (name === "Lock") {
          const { owner, revision } = await this.coordination.acquire(buffer(r.name), int64(r.lease).toString(), Buffer.alloc(0), identity, signal);
          return this.decorate({ key: owner.key, header: { revision } });
        }
        if (name === "Unlock") {
          const value = await this.apply({ kind: "delete", request: { key: buffer(r.key) } }, identity);
          return this.decorate(value);
        }
        return invalid("unknown lock method");
      case "Election":
        if (name === "Campaign") {
          const { owner: leader, revision } = await this.coordination.acquire(buffer(r.name), int64(r.lease).toString(), buffer(r.value), identity, signal, true);
          return this.decorate({ leader, header: { revision } });
        }
        if (name === "Leader") {
          const result = await this.coordination.leader(buffer(r.name), identity);
          return this.decorate({ kv: result.kv, header: { revision: result.revision } });
        }
        if (name === "Proclaim" || name === "Resign") {
          if (!r.leader) throw new EtcdError(RpcCode.Unknown, '"leader" field must be provided');
          const leader: LeaderKey = { name: buffer(r.leader.name), key: buffer(r.leader.key),
            rev: int64(r.leader.rev).toString(), lease: int64(r.leader.lease).toString() };
          if (name === "Proclaim") await this.coordination.proclaim(leader, buffer(r.value), identity);
          else await this.coordination.resign(leader, identity);
          return this.decorate({});
        }
        return invalid("unknown election method");
    }
  }

  private async auth(name: string, r: Wire, identity?: AuthIdentity): Promise<Wire> {
    const auth = this.raft.state.auth;
    if (["UserGet", "UserList", "RoleGet", "RoleList"].includes(name)) {
      await this.raft.linearizeLocal();
      if (auth.enabled) auth.requireIdentity(identity);
      if (name === "UserGet") {
        if (auth.enabled && identity?.name !== r.name) this.admin(identity);
        return this.decorate({ roles: auth.userRoles(String(r.name ?? "")) });
      }
      if (name === "RoleGet") {
        if (auth.enabled && !auth.userRoles(identity!.name).includes(String(r.role ?? ""))) this.admin(identity);
        return this.decorate({ perm: auth.rolePermissions(String(r.role ?? "")) });
      }
      this.admin(identity);
      return this.decorate(name === "UserList" ? { users: auth.userNames() } : { roles: auth.roleNames() });
    }
    this.admin(identity);
    let command: AuthCommand;
    switch (name) {
      case "AuthEnable": command = { kind: "enable" }; break;
      case "AuthDisable": command = { kind: "disable" }; break;
      case "UserAdd": {
        const noPassword = Boolean(r.options?.no_password);
        const password = noPassword ? "" : await passwordHash(String(r.password ?? ""), this.raft.bcryptCost);
        command = { kind: "userAdd", name: String(r.name ?? ""), password, noPassword };
        break;
      }
      case "UserDelete": command = { kind: "userDelete", name: String(r.name ?? "") }; break;
      case "UserChangePassword":
        command = { kind: "userChangePassword", name: String(r.name ?? ""),
          ...(r.password ? { password: await passwordHash(String(r.password), this.raft.bcryptCost) }
            : { encodedPassword: String(r.hashedPassword ?? "") }) };
        break;
      case "UserGrantRole": command = { kind: "userGrantRole", user: String(r.user ?? ""), role: String(r.role ?? "") }; break;
      case "UserRevokeRole": command = { kind: "userRevokeRole", name: String(r.name ?? ""), role: String(r.role ?? "") }; break;
      case "RoleAdd": command = { kind: "roleAdd", name: String(r.name ?? "") }; break;
      case "RoleDelete": command = { kind: "roleDelete", role: String(r.role ?? "") }; break;
      case "RoleGrantPermission": {
        if (!r.perm) return invalid("permission not given");
        const type = enumeration(r.perm.permType, ["READ", "WRITE", "READWRITE"]);
        command = { kind: "roleGrantPermission", name: String(r.name ?? ""), permission: {
          permType: ["READ", "WRITE", "READWRITE"].indexOf(type), key: buffer(r.perm.key),
          ...(r.perm.range_end ? { range_end: buffer(r.perm.range_end) } : {}),
        } };
        break;
      }
      case "RoleRevokePermission":
        command = { kind: "roleRevokePermission", role: String(r.role ?? ""), key: buffer(r.key),
          ...(r.range_end ? { range_end: buffer(r.range_end) } : {}) };
        break;
      default: return invalid("unknown auth method");
    }
    await this.apply({ kind: "auth", command }, identity);
    return this.decorate({});
  }

  private async cluster(name: string, r: Wire, identity?: AuthIdentity, token?: string): Promise<Wire> {
    if (name === "MemberList") {
      if (r.linearizable) await this.raft.linearizeLocal();
      return this.decorate({ members: membersWire(this.raft.configuration) });
    }
    this.admin(identity);
    let change: MembershipChange;
    let added: string | undefined;
    if (name === "MemberAdd") {
      const peerUrls = urls(r.peerURLs);
      added = memberId(peerUrls, "", Math.floor(Date.now() / 1000));
      change = { kind: "add", member: { id: added, name: "", peerUrls, clientUrls: [], learner: Boolean(r.isLearner) } };
    } else if (name === "MemberRemove") change = { kind: "remove", id: uint(r.ID) };
    else if (name === "MemberPromote") change = { kind: "promote", id: uint(r.ID) };
    else if (name === "MemberUpdate") change = { kind: "update", id: uint(r.ID),
      peerUrls: Array.isArray(r.peerURLs) ? r.peerURLs.map(String) : [] };
    else return invalid("unknown cluster method");
    const result = await this.raft.execute({ kind: "membership", change, ...(identity ? { identity } : {}),
      ...(token ? { token: token.replace(/^Bearer\s+/i, "") } : {}) });
    const config = result.value as Configuration;
    return this.decorate({ members: membersWire(config), ...(added ? { member: memberWire(config.members.find((m) => m.id === added)!) } : {}) });
  }

  private async maintenance(name: string, r: Wire, identity?: AuthIdentity): Promise<Wire> {
    const state = this.raft.state;
    if (name === "Status") {
      const size = this.raft.storageSize();
      return this.decorate({ version: ETCD_VERSION, leader: this.raft.leaderId ?? "0",
        raftIndex: String(this.raft.commitIndex), raftTerm: String(this.raft.currentTerm),
        raftAppliedIndex: String(this.raft.appliedIndex), dbSize: String(size.total), dbSizeInUse: String(size.used),
        dbSizeQuota: String(this.raft.quotaBackendBytes), storageVersion: state.versions.storage,
        downgradeInfo: { enabled: state.versions.downgrade?.enabled ?? false, targetVersion: state.versions.downgrade?.targetVersion ?? "" },
        isLearner: this.raft.configuration.members.find((m) => m.id === this.raft.id)?.learner ?? false,
        errors: [...(this.raft.leaderId ? [] : ["etcdserver: no leader"]),
          ...state.alarms().map((a) => `${a.memberId === "0" ? "" : "memberID:" + a.memberId + "  "}alarm:${a.alarm}`)] });
    }
    if (name === "Alarm") {
      const action = enumeration(r.action, ["GET", "ACTIVATE", "DEACTIVATE"]);
      let alarms = state.alarms();
      if (action !== "GET") {
        this.admin(identity);
        const alarm = enumeration(r.alarm, ["NONE", "NOSPACE", "CORRUPT"]);
        if (alarm === "NONE") return this.decorate({ alarms: [] });
        const memberId = uint(r.memberID);
        alarms = await this.apply({ kind: "alarm", action: action as "ACTIVATE" | "DEACTIVATE",
          memberId: action === "ACTIVATE" && memberId === "0" ? this.raft.id : memberId,
          alarm: alarm as "NOSPACE" | "CORRUPT" }, identity) as typeof alarms;
      }
      return this.decorate({ alarms: alarms.map((a) => ({ memberID: a.memberId, alarm: a.alarm })) });
    }
    this.admin(identity);
    if (name === "Defragment") { await this.defragment(); return {}; }
    if (name === "Hash" || name === "HashKV") {
      return this.decorate(name === "HashKV" ? state.mvcc.hash(int64(r.revision))
        : { hash: hashBackend(exportEtcdSnapshot(this.raft.exportSnapshot())) });
    }
    if (name === "MoveLeader") {
      if (!this.raft.isLeader) throw new EtcdError(RpcCode.FailedPrecondition, "etcdserver: not leader");
      await this.raft.transferLeadership(uint(r.targetID)); return {};
    }
    if (name === "Downgrade") {
      const action = enumeration(r.action, ["VALIDATE", "ENABLE", "CANCEL"]);
      await this.raft.linearizeLocal();
      const current = state.versions.cluster;
      if (!current) throw new EtcdError(RpcCode.Unavailable, "etcdserver: cluster version is unavailable");
      const responseVersion = current.split(".").slice(0, 2).join(".");
      if (action === "CANCEL") {
        if (state.versions.downgrade?.enabled) await this.apply({ kind: "downgrade", enabled: false, version: "" }, identity);
        return this.decorate({ version: responseVersion });
      }
      const match = /^(\d+)\.(\d+)(?:\.(\d+)(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?)?$/.exec(String(r.version ?? ""));
      if (!match) throw new EtcdError(RpcCode.InvalidArgument, "etcdserver: wrong downgrade target version format");
      const target = `${Number(match[1])}.${Number(match[2])}.0`;
      const [major, minor] = current.split(".").map(Number);
      if (target !== `${major}.${minor! - 1}.0`) throw new EtcdError(RpcCode.InvalidArgument, "etcdserver: invalid downgrade target version");
      if (state.versions.downgrade?.enabled) throw new EtcdError(RpcCode.FailedPrecondition, "etcdserver: cluster has a downgrade job in progress");
      if (action === "ENABLE") await this.apply({ kind: "downgrade", enabled: true, version: target }, identity);
      return this.decorate({ version: responseVersion });
    }
    return invalid("unknown maintenance method");
  }

  async snapshot(context: RpcContext): Promise<Buffer> {
    const identity = await this.authorize(context);
    this.admin(identity);
    await this.raft.linearizeLocal();
    this.admin(identity);
    this.raft.flushBackend();
    const snapshot = this.raft.exportSnapshot();
    const data = exportEtcdSnapshot(snapshot, this.raft.storageSize().total);
    return Buffer.concat([data, createHash("sha256").update(data).digest()]);
  }
}
