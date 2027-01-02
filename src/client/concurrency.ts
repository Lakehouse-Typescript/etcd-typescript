import { setTimeout as delay } from "node:timers/promises";
import { int64 } from "../core/bytes.js";
import { etcdError, EtcdError, RpcCode } from "../core/errors.js";
import type { Compare, Int64Text, KeyValue } from "../core/messages.js";
import type { EtcdClient } from "./client.js";
import { bytes, compare, CompactedError, op, type Key } from "./operations.js";
import type { Lease } from "./lease.js";
import type { CallOptions } from "./transport.js";
import { checkFormat, decodeEntry, type EntryOf, type FormatOption, type ValueFormat } from "./values.js";

/** A lease that renews itself, from `client.session()`. Locks and leaderships of the session end with it. */
export class Session {
  private readonly controller = new AbortController();
  /** Aborts when the session has ended, also when the connection was lost for too long. Pass it to work that needs the lock. */
  readonly signal = this.controller.signal;

  private constructor(
    readonly client: EtcdClient,
    /** The lease of the session. Keys written with it disappear when the session ends. */
    readonly lease: Lease,
  ) {
    void lease.keepAlive().finally(() => this.controller.abort(new EtcdError(RpcCode.FailedPrecondition, "Session expired")));
  }

  /** Creates a session. `client.session()` is the short form. */
  static async create(client: EtcdClient, ttl: number, options?: CallOptions): Promise<Session> {
    if (!Number.isSafeInteger(ttl) || ttl < 1) throw new EtcdError(RpcCode.InvalidArgument, "Session TTL must be a positive integer");
    return new Session(client, await client.grantLease(ttl, options));
  }

  /** Stops renewing without ending the lease, so its keys stay until the lease runs out. */
  orphan(): void { this.lease.stop(); this.controller.abort(new EtcdError(RpcCode.FailedPrecondition, "Session closed")); }
  /** Ends the session: its locks and leaderships are released and its keys deleted. Does nothing when it has already ended. */
  async close(options?: CallOptions): Promise<void> {
    this.orphan();
    try { await this.lease.revoke(options); }
    catch (error) { if (!(error instanceof EtcdError && error.code === "NOT_FOUND")) throw error; }
  }

  /** Closes the session at the end of an `await using` block, which releases its locks and leaderships. */
  [Symbol.asyncDispose](): Promise<void> { return this.close(); }
}

interface Ownership { key: Buffer; revision: Int64Text }

/**
 * How a session uses a key. The key is named after the lease, so all objects of the session with the same name share it.
 * `count` has the calls that wait and the objects that own it, and only the last one may delete the key.
 */
interface KeyUse { count: number; cleaning?: Promise<unknown> | undefined }
const sessionKeys = new WeakMap<Session, Map<string, KeyUse>>();
/** How long a failed call waits until its key is deleted. After that this goes on in the background. */
const CLEANUP_MS = 1000;

class Queue {
  private current: Ownership | undefined;
  protected readonly prefix: Buffer;
  private readonly key: Buffer;

  constructor(protected readonly client: EtcdClient, name: Key, protected readonly session: Session) {
    this.prefix = Buffer.concat([bytes(name), Buffer.from("/")]);
    if (session.client !== client) throw new EtcdError(RpcCode.InvalidArgument, "Session belongs to another client");
    this.key = Buffer.concat([this.prefix, Buffer.from(int64(session.lease.id).toString(16))]);
  }

  private get use(): KeyUse {
    let keys = sessionKeys.get(this.session);
    if (!keys) sessionKeys.set(this.session, keys = new Map());
    const name = this.key.toString("latin1");
    let use = keys.get(name);
    if (!use) keys.set(name, use = { count: 0 });
    return use;
  }

  private leave(use: KeyUse): void {
    use.count--;
    if (!use.count && !use.cleaning) sessionKeys.get(this.session)?.delete(this.key.toString("latin1"));
  }

  protected get owner(): Ownership | undefined { return this.current; }
  protected set owner(owner: Ownership | undefined) {
    const before = this.current, use = this.use;
    this.current = owner;
    if (owner && !before) use.count++;
    if (!owner && before) this.leave(use);
  }

  protected async acquire(value: Key, wait: boolean, options: CallOptions = {}, updateValue = false): Promise<Buffer | undefined> {
    if (options.timeoutMs === undefined) return this.acquireWithOptions(value, wait, options, updateValue);
    if (!Number.isSafeInteger(options.timeoutMs) || options.timeoutMs < 0 || options.timeoutMs > 2_147_483_647) {
      throw new EtcdError(RpcCode.InvalidArgument, "Invalid acquisition timeout");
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
    try { return await this.enter(value, wait, options, updateValue); }
    catch (cause) {
      if (options.signal?.aborted) throw etcdError(cause, options.signal);
      throw this.session.signal.aborted ? new EtcdError(RpcCode.FailedPrecondition, "Session expired", { cause }) : cause;
    }
  }

  private async enter(value: Key, wait: boolean, options: CallOptions, updateValue: boolean): Promise<Buffer | undefined> {
    const signal = options.signal ? AbortSignal.any([options.signal, this.session.signal]) : this.session.signal;
    const { use } = this;
    use.count++;
    try {
      // An earlier call may still be deleting the key.
      while (use.cleaning && !signal.aborted) await Promise.race([use.cleaning, delay(50, undefined, { ref: false })]);
      if (signal.aborted) throw etcdError(undefined, signal);
      return await this.compete(use, value, wait, { ...options, signal }, updateValue);
    } finally { this.leave(use); }
  }

  /** Deletes the key of a call that failed, unless the session still uses it elsewhere. */
  private async abandon(use: KeyUse, owned: Compare): Promise<void> {
    if (use.count > 1) return;
    use.cleaning = this.client.transaction().if(owned).then(op.delete(this.key)).commit().catch(() => undefined).finally(() => {
      use.cleaning = undefined;
      use.count++;
      this.leave(use);
    });
    await Promise.race([use.cleaning, delay(CLEANUP_MS, undefined, { ref: false })]);
  }

  private async compete(use: KeyUse, value: Key, wait: boolean, call: CallOptions & { signal: AbortSignal },
    updateValue: boolean): Promise<Buffer | undefined> {
    const { key } = this, { signal } = call;
    const first = op.range(this.prefix, { prefix: true, sortTarget: "CREATE", sortOrder: "ASCEND", limit: 1 });
    const response = await this.client.transaction()
      .if(compare(key, "CREATE", "EQUAL", "0"))
      .then(op.put(key, value, { lease: this.session.lease.id }), first)
      .else(op.range(key), first).commit(call).catch(async (error: unknown) => {
        // The key may be there although the answer is missing. Without this it would block everyone until the session ends.
        await this.abandon(use, compare(key, "LEASE", "EQUAL", this.session.lease.id));
        throw error;
      });
    const existing = response.succeeded ? undefined : response.responses[0].response_range.kvs[0];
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
        const result = await this.client.range(this.prefix, {
          prefix: true, sortTarget: "CREATE", sortOrder: "DESCEND", maxCreateRevision: int64(revision) - 1n, limit: 1, ...call,
        });
        const previous = result.kvs[0];
        if (!previous) {
          const self = await this.client.range(key, call);
          if (self.kvs[0]?.create_revision !== revision) throw new EtcdError(RpcCode.FailedPrecondition, "Session expired");
          this.owner = ownership;
          return Buffer.from(key);
        }
        if (!wait) {
          if (use.count === 1) await this.release(ownership);
          return undefined;
        }
        try {
          for await (const change of this.client.watch(previous.key, {
            startRevision: int64(result.header.revision) + 1n, signal,
          })) {
            if (change.events?.some((event) => event.type === "DELETE")) break;
          }
        } catch (error) {
          if (!(error instanceof CompactedError)) throw error;
        }
        if (signal.aborted) throw new EtcdError(RpcCode.Cancelled, "Acquisition cancelled");
      }
    } catch (error) {
      await this.abandon(use, compare(key, "CREATE", "EQUAL", revision));
      throw error;
    }
  }

  protected async release(owner: Ownership, options?: CallOptions): Promise<void> {
    await this.client.transaction().if(compare(owner.key, "CREATE", "EQUAL", owner.revision))
      .then(op.delete(owner.key)).commit(options);
  }

  /** Releases the lock or the leadership. Does nothing when it is not held. */
  async unlock(options?: CallOptions): Promise<void> {
    const { owner } = this;
    if (!owner) return;
    if (this.use.count === 1) await this.release(owner, options);
    if (this.owner === owner) this.owner = undefined;
  }

  /** Gives up the lock or the leadership at the end of an `await using` block. */
  [Symbol.asyncDispose](): Promise<void> { return this.unlock(); }

  /** Whether this object holds the lock or the leadership and its session is still alive. */
  get held(): boolean { return this.owner !== undefined && !this.session.signal.aborted; }

  /** A comparison for `client.transaction().if(...)` that succeeds while the lock or leadership is held. It is not a boolean: use `held` for that. */
  isOwner(): Compare {
    if (!this.owner) throw new EtcdError(RpcCode.FailedPrecondition, "Lock is not held");
    return compare(this.owner.key, "CREATE", "EQUAL", this.owner.revision);
  }
}

/**
 * A lock that one session in the cluster can hold, from `client.mutex()`. It is released with `unlock()` or when the session ends.
 * Several objects of a session with the same name hold the lock together, and it is free after the last one released it.
 */
export class Mutex extends Queue {
  /** Waits until the lock is free and takes it. `timeoutMs` or `signal` limits the wait. The result is the key that marks the owner. */
  lock(options?: CallOptions): Promise<Buffer> { return this.acquire("", true, options) as Promise<Buffer>; }
  /** Takes the lock if it is free, and returns whether it did. */
  async tryLock(options?: CallOptions): Promise<boolean> { return (await this.acquire("", false, options)) !== undefined; }
}

/** An election of one leader, from `client.election()`. */
export class Election extends Queue {
  /** Waits until this client is the leader. Other clients read `value` with `leader()` or `observe()`, so use it for a name or an address. */
  campaign(value: Key, options?: CallOptions): Promise<Buffer> { return this.acquire(value, true, options, true) as Promise<Buffer>; }

  /** Changes the value of the leader. Fails with `FAILED_PRECONDITION` when this client is no longer the leader. */
  async proclaim(value: Key, options?: CallOptions): Promise<void> {
    if (!this.owner) throw new EtcdError(RpcCode.FailedPrecondition, "Not election leader");
    const response = await this.client.transaction().if(this.isOwner())
      .then(op.put(this.owner.key, value, { lease: this.session.lease.id })).commit(options);
    if (!response.succeeded) {
      this.owner = undefined;
      throw new EtcdError(RpcCode.FailedPrecondition, "Not election leader");
    }
  }

  /** Gives up the leadership, and the next candidate takes over. */
  resign(options?: CallOptions): Promise<void> { return this.unlock(options); }

  /** Reads the entry of the current leader as text, JSON, schema output, or decoded bytes. */
  leader<Format extends ValueFormat>(options: CallOptions & FormatOption<Format>): Promise<EntryOf<Format> | undefined>;
  /** Reads the entry of the current leader, whose value is the one passed to `campaign` or `proclaim`. */
  leader(options?: CallOptions): Promise<KeyValue | undefined>;
  async leader(options?: CallOptions): Promise<unknown> {
    const result = await this.client.range(this.prefix, { prefix: true, sortTarget: "CREATE", sortOrder: "ASCEND", limit: 1, ...options });
    return result.kvs[0];
  }

  /** Yields the entry of each new leader as text, JSON, schema output, or decoded bytes. */
  observe<Format extends ValueFormat>(options: CallOptions & FormatOption<Format>): AsyncGenerator<EntryOf<Format>>;
  /** Yields the entry of each new leader and each value it proclaims. */
  observe(options?: CallOptions): AsyncGenerator<KeyValue>;
  async *observe(options: CallOptions & Partial<FormatOption<ValueFormat>> = {}): AsyncGenerator<unknown> {
    const format = options.as;
    checkFormat(format);
    for await (const response of this.client.readStream<{ kv: KeyValue }>(
      "Election", "Observe", { name: this.prefix.subarray(0, -1) }, options,
    )) {
      const kv = response.kv;
      const entry: KeyValue = { key: kv.key ?? Buffer.alloc(0), value: kv.value ?? Buffer.alloc(0),
        create_revision: kv.create_revision ?? "0", mod_revision: kv.mod_revision ?? "0",
        version: kv.version ?? "0", lease: kv.lease ?? "0" };
      yield format === undefined ? entry : await decodeEntry(entry, format);
    }
  }
}
