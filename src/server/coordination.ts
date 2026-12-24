import { inRange, int64, int64Text, prefixEnd } from "../core/bytes.js";
import { EtcdError, RpcCode } from "../core/errors.js";
import type { AuthIdentity } from "../core/auth.js";
import type { Int64, Int64Text, KeyValue, RangeResponse } from "../core/messages.js";
import { LEASE_GRANT_COST, putCost, txnCost } from "../core/quota.js";
import type { Command } from "../core/state.js";
import type { Raft } from "../raft/node.js";

export interface LeaderKey { name: Buffer; key: Buffer; rev: Int64Text; lease: Int64Text }
interface Acquisition { owner: LeaderKey; revision: string }

export class Coordination {
  constructor(private readonly raft: Raft, private readonly checkQuota: (cost: number) => Promise<void>) {}

  private async apply(command: Command, identity?: AuthIdentity): Promise<unknown> {
    if (command.kind === "leaseGrant") await this.checkQuota(LEASE_GRANT_COST);
    if (command.kind === "put") await this.checkQuota(putCost(command.request));
    if (command.kind === "txn") await this.checkQuota(txnCost(command.request));
    const result = await this.raft.execute({ kind: "apply", entry: { command, ...(identity ? { identity } : {}) } });
    return result.value;
  }

  private waitForChange(signal?: AbortSignal): Promise<void> {
    if (signal?.aborted) return Promise.reject(new EtcdError(RpcCode.Cancelled, "Request cancelled"));
    return new Promise((resolve, reject) => {
      const cleanup = () => { unsubscribe(); signal?.removeEventListener("abort", abort); };
      const unsubscribe = this.raft.onApplied(() => { cleanup(); resolve(); });
      const abort = () => { cleanup(); reject(new EtcdError(RpcCode.Cancelled, "Request cancelled")); };
      signal?.addEventListener("abort", abort, { once: true });
    });
  }

  private range(name: Buffer, identity?: AuthIdentity, maxCreate?: Int64): RangeResponse {
    const prefix = Buffer.concat([name, Buffer.from("/")]);
    this.raft.state.auth.requireRange(identity, prefix, prefixEnd(prefix), false);
    return this.raft.state.mvcc.range({
      key: prefix, range_end: prefixEnd(prefix), sort_target: "CREATE",
      sort_order: maxCreate === undefined ? "ASCEND" : "DESCEND", limit: "1",
      ...(maxCreate === undefined ? {} : { max_create_revision: maxCreate }),
    });
  }

  async acquire(name: Buffer, leaseId: string, value: Buffer, identity?: AuthIdentity, signal?: AbortSignal,
    election = false): Promise<Acquisition> {
    let lease = int64(leaseId);
    if (!lease) {
      const id = this.raft.state.leases.newId();
      await this.apply({ kind: "leaseGrant", id: id.toString(), ttl: "60", now: Date.now().toString() }, identity);
      lease = id;
    }
    const prefix = Buffer.concat([name, Buffer.from("/")]);
    const key = Buffer.concat([prefix, Buffer.from(lease.toString(16))]);
    const response = await this.apply({ kind: "txn", request: {
      compare: [{ key, target: "CREATE", result: "EQUAL", create_revision: "0" }],
      success: [{ request_put: { key, value, lease: int64Text(lease) } }],
      failure: [{ request_range: { key } }],
    } }, identity) as { succeeded: boolean; header: { revision: Int64Text }; responses: Array<{ response_range?: RangeResponse }> };
    const rev = response.succeeded ? response.header.revision : response.responses[0]?.response_range?.kvs[0]?.create_revision;
    if (!rev) throw new EtcdError(RpcCode.FailedPrecondition, "etcdserver: session expired");
    const owner = { name: Buffer.from(name), key, rev, lease: int64Text(lease) };
    const existing = response.responses[0]?.response_range?.kvs[0];
    if (election && !response.succeeded && existing && !Buffer.from(existing.value).equals(value)) {
      try { await this.proclaim(owner, value, identity); }
      catch (error) { await this.resign(owner, identity).catch(() => undefined); throw error; }
    }
    try {
      await this.raft.linearizeLocal();
      while (true) {
        if (signal?.aborted) throw new EtcdError(RpcCode.Cancelled, "Request cancelled");
        const previous = this.range(name, identity, int64(rev) - 1n).kvs[0];
        if (!previous) {
          const self = this.raft.state.mvcc.range({ key }).kvs[0];
          if (self?.create_revision !== rev) throw new EtcdError(RpcCode.FailedPrecondition, "etcdserver: session expired");
          return { owner, revision: election ? response.header.revision : this.raft.state.mvcc.revision.toString() };
        }
        await this.waitForChange(signal);
      }
    } catch (error) {
      await this.resign(owner, identity).catch(() => undefined);
      throw error;
    }
  }

  async proclaim(leader: LeaderKey, value: Buffer, identity?: AuthIdentity): Promise<void> {
    const response = await this.apply({ kind: "txn", request: {
      compare: [{ key: leader.key, target: "CREATE", result: "EQUAL", create_revision: leader.rev }],
      success: [{ request_put: { key: leader.key, value, lease: leader.lease } }],
    } }, identity) as { succeeded: boolean };
    if (!response.succeeded) throw new EtcdError(RpcCode.Unknown, "election: not leader");
  }

  async resign(leader: LeaderKey, identity?: AuthIdentity): Promise<void> {
    await this.apply({ kind: "txn", request: {
      compare: [{ key: leader.key, target: "CREATE", result: "EQUAL", create_revision: leader.rev }],
      success: [{ request_delete_range: { key: leader.key } }],
    } }, identity);
  }

  async leader(name: Buffer, identity?: AuthIdentity): Promise<{ kv: KeyValue; revision: string }> {
    await this.raft.linearizeLocal();
    const result = this.range(name, identity);
    if (!result.kvs[0]) throw new EtcdError(RpcCode.Unknown, "election: no leader");
    return { kv: result.kvs[0], revision: result.header.revision };
  }

  async *observe(name: Buffer, identity?: AuthIdentity, signal?: AbortSignal): AsyncGenerator<{ kv: KeyValue; revision: string }> {
    const store = this.raft.state.mvcc;
    const prefix = Buffer.concat([name, Buffer.from("/")]), end = prefixEnd(prefix);
    let next = 0n, leader: Buffer | undefined;
    while (!signal?.aborted) {
      if (next === 0n) {
        await this.raft.linearizeLocal();
        const result = this.range(name, identity), kv = result.kvs[0];
        next = int64(result.header.revision) + 1n;
        leader = kv?.key;
        if (kv) yield { kv, revision: result.header.revision };
      }
      this.raft.state.auth.requireRange(identity, prefix, end, false);
      if (next <= store.compactRevision) return;
      if (next <= store.revision) {
        const current = store.revision;
        for (const [revision, events] of store.replay(next)) {
          next = revision + 1n;
          for (const event of events) {
            if (leader) {
              if (!Buffer.from(event.kv.key).equals(leader)) continue;
              if (event.type === "DELETE") { leader = undefined; next = 0n; break; }
              yield { kv: event.kv, revision: revision.toString() };
            } else if (event.type === "PUT" && inRange(event.kv.key, prefix, end)) {
              leader = event.kv.key;
              yield { kv: event.kv, revision: revision.toString() };
            }
          }
          if (next === 0n) break;
        }
        if (next !== 0n && next <= current) next = current + 1n;
        continue;
      }
      await this.waitForChange(signal);
    }
  }
}
