import { int64, prefixEnd } from "../core/bytes.js";
import { EtcdError, RpcCode } from "../core/errors.js";
import type { KeyValue } from "../core/messages.js";
import { bytes, compare, CompactedError, op, type EtcdClient, type Key } from "./client.js";
import type { Lease } from "./lease.js";
import type { CallOptions } from "./transport.js";

export class Session {
  private readonly controller = new AbortController();
  readonly signal = this.controller.signal;

  private constructor(readonly client: EtcdClient, readonly lease: Lease) {
    void lease.keepAlive().finally(() => this.controller.abort());
  }

  static async create(client: EtcdClient, ttl: number): Promise<Session> {
    if (!Number.isSafeInteger(ttl) || ttl < 1) throw new Error("Session TTL must be a positive integer");
    return new Session(client, await client.grantLease(ttl));
  }

  orphan(): void { this.lease.stop(); this.controller.abort(); }
  async close(): Promise<void> { this.orphan(); await this.lease.revoke(); }
}

interface Ownership { key: Buffer; revision: string }

class Queue {
  protected owner: Ownership | undefined;
  protected readonly prefix: Buffer;

  constructor(protected readonly client: EtcdClient, name: Key, protected readonly session: Session) {
    this.prefix = Buffer.concat([bytes(name), Buffer.from("/")]);
    if (session.client !== client) throw new Error("Session belongs to another client");
  }

  protected async acquire(value: Key, wait: boolean, options: CallOptions = {}, updateValue = false): Promise<Buffer | undefined> {
    if (options.timeoutMs === undefined) return this.acquireWithOptions(value, wait, options, updateValue);
    if (!Number.isSafeInteger(options.timeoutMs) || options.timeoutMs < 0 || options.timeoutMs > 2_147_483_647) {
      throw new Error("Invalid acquisition timeout");
    }
    const deadline = new AbortController();
    const expired = () => new EtcdError(RpcCode.DeadlineExceeded, "Acquisition deadline exceeded");
    if (!options.timeoutMs) throw expired();
    const timer = setTimeout(() => deadline.abort(), options.timeoutMs);
    timer.unref();
    const signal = options.signal ? AbortSignal.any([options.signal, deadline.signal]) : deadline.signal;
    try { return await this.acquireWithOptions(value, wait, { ...options, signal }, updateValue); }
    catch (error) { if (deadline.signal.aborted) throw expired(); throw error; }
    finally { clearTimeout(timer); }
  }

  private async acquireWithOptions(value: Key, wait: boolean, options: CallOptions, updateValue: boolean): Promise<Buffer | undefined> {
    const signal = options.signal ? AbortSignal.any([options.signal, this.session.signal]) : this.session.signal;
    const call = { ...options, signal };
    const key = Buffer.concat([this.prefix, Buffer.from(int64(this.session.lease.id).toString(16))]);
    const first = op.range(this.prefix, { range_end: prefixEnd(this.prefix), sort_target: "CREATE", sort_order: "ASCEND", limit: "1" });
    const response = await this.client.transaction()
      .if(compare(key, "CREATE", "EQUAL", "0"))
      .then(op.put(key, value, { lease: this.session.lease.id }), first)
      .else(op.range(key), first).commit(call);
    const existing = response.responses?.[0]?.response_range?.kvs?.[0];
    const revision = response.succeeded ? response.header.revision : existing?.create_revision;
    if (!revision) throw new EtcdError(RpcCode.FailedPrecondition, "Session expired");
    const ownership = { key, revision };
    try {
      if (updateValue && existing && !Buffer.from(existing.value).equals(bytes(value))) {
        const updated = await this.client.transaction().if(compare(key, "CREATE", "EQUAL", revision))
          .then(op.put(key, value, { lease: this.session.lease.id })).commit(call);
        if (!updated.succeeded) throw new EtcdError(RpcCode.FailedPrecondition, "Not election leader");
      }
      while (true) {
        const result = await this.client.range({
          key: this.prefix, range_end: prefixEnd(this.prefix), sort_target: "CREATE", sort_order: "DESCEND",
          max_create_revision: (int64(revision) - 1n).toString(), limit: "1",
        }, call);
        const previous = result.kvs[0];
        if (!previous) {
          const self = await this.client.range({ key }, call);
          if (self.kvs[0]?.create_revision !== revision) throw new EtcdError(RpcCode.FailedPrecondition, "Session expired");
          this.owner = ownership;
          return Buffer.from(key);
        }
        if (!wait) { await this.release(ownership); return undefined; }
        try {
          for await (const change of this.client.watch(previous.key, {
            startRevision: (int64(result.header.revision) + 1n).toString(), signal,
          })) {
            if (change.events?.some((event) => event.type === "DELETE")) break;
          }
        } catch (error) {
          if (!(error instanceof CompactedError)) throw error;
        }
        if (signal.aborted) throw new EtcdError(RpcCode.Cancelled, "Acquisition cancelled");
      }
    } catch (error) {
      await this.release(ownership).catch(() => undefined);
      throw error;
    }
  }

  protected async release(owner: Ownership): Promise<void> {
    await this.client.transaction().if(compare(owner.key, "CREATE", "EQUAL", owner.revision))
      .then(op.delete(owner.key)).commit();
  }

  async unlock(): Promise<void> {
    const owner = this.owner;
    if (!owner) return;
    await this.release(owner);
    this.owner = undefined;
  }

  isOwner() {
    if (!this.owner) throw new EtcdError(RpcCode.FailedPrecondition, "Lock is not held");
    return compare(this.owner.key, "CREATE", "EQUAL", this.owner.revision);
  }
}

export class Mutex extends Queue {
  lock(options?: CallOptions): Promise<Buffer> { return this.acquire("", true, options) as Promise<Buffer>; }
  async tryLock(options?: CallOptions): Promise<boolean> { return (await this.acquire("", false, options)) !== undefined; }
}

export class Election extends Queue {
  campaign(value: Key, options?: CallOptions): Promise<Buffer> { return this.acquire(value, true, options, true) as Promise<Buffer>; }

  async proclaim(value: Key, options?: CallOptions): Promise<void> {
    if (!this.owner) throw new EtcdError(RpcCode.FailedPrecondition, "Not election leader");
    const response = await this.client.transaction().if(this.isOwner())
      .then(op.put(this.owner.key, value, { lease: this.session.lease.id })).commit(options);
    if (!response.succeeded) {
      this.owner = undefined;
      throw new EtcdError(RpcCode.FailedPrecondition, "Not election leader");
    }
  }

  resign(): Promise<void> { return this.unlock(); }

  async leader(options?: CallOptions): Promise<KeyValue | undefined> {
    const result = await this.client.range({
      key: this.prefix, range_end: prefixEnd(this.prefix), sort_target: "CREATE", sort_order: "ASCEND", limit: "1",
    }, options);
    return result.kvs[0];
  }

  async *observe(options: CallOptions = {}): AsyncGenerator<KeyValue> {
    for await (const response of this.client.readStream<{ kv: KeyValue }>(
      "Election", "Observe", { name: this.prefix.subarray(0, -1) }, options,
    )) {
      const kv = response.kv;
      yield { key: kv.key ?? Buffer.alloc(0), value: kv.value ?? Buffer.alloc(0),
        create_revision: kv.create_revision ?? "0", mod_revision: kv.mod_revision ?? "0",
        version: kv.version ?? "0", lease: kv.lease ?? "0" };
    }
  }
}
