import { leaseNow } from "../core/lease-clock.js";
import { setTimeout as delay } from "node:timers/promises";
import { prefixEnd, int64 } from "../core/bytes.js";
import { etcdError, EtcdError, RpcCode } from "../core/errors.js";
import type {
  Compare, CompareResult, CompareTarget, DeleteOp, DeleteRequest, DeleteResponse, Header, Int64, Int64Text, KeyValue, PutOp, PutRequest,
  PutResponse, RangeOp, RangeRequest, RangeResponse, RequestOp, ResponseOp, TransactionResult, TxnOp, TxnRequest, TxnResponse, WatchEvent,
} from "../core/messages.js";
import { method as rpcMethod, type ServiceName } from "../protocol/schema.js";
import { GrpcTransport, serialize, type CallOptions, type ClientOptions } from "./transport.js";
import { Lease } from "./lease.js";
import { Election, Mutex, Session } from "./concurrency.js";
import { AuthClient, ClusterClient, MaintenanceClient } from "./admin.js";
import { namedOption, splitOptions, splitReadOptions, type DeleteOptions, type GetOptions, type OperationOptions, type PutOptions,
  type RangeOptions } from "./options.js";
import { checkFormat, decodeEntry, decodeEvent, type EntryOf, type EventOf, type FormatOption,
  type ValueFormat, type ValueOf } from "./values.js";

/** A key or value to send: text, which is sent as UTF-8, or bytes. */
export type Key = string | Uint8Array;
/** Copies text or bytes into a `Buffer`. */
export function bytes(value: Key): Buffer { return typeof value === "string" ? Buffer.from(value) : Buffer.from(value); }

/** Options for watching keys. */
export interface WatchOptions extends CallOptions {
  /** Watch every key from the key up to this one, which is not included. */
  rangeEnd?: Key | undefined;
  /** Watch every key that starts with the key. An empty key watches all keys. */
  prefix?: boolean | undefined;
  /** The first revision to report, for continuing after a read: `BigInt(response.header.revision) + 1n`. By default a watch reports changes from now on. */
  startRevision?: Int64 | undefined;
  /** Report the entry before each change as `prev_kv`. */
  previous?: boolean | undefined;
  /** Also yield responses without events while nothing changes, which tell the current revision. */
  progress?: boolean | undefined;
  /** Leave out writes. */
  filterPut?: boolean | undefined;
  /** Leave out deletions. */
  filterDelete?: boolean | undefined;
}

/** What is left of a lease. */
export interface LeaseStatus {
  ID: Int64Text;
  /** The seconds left, or -1 when the lease does not exist. */
  TTL: Int64Text;
  /** The seconds that the lease was granted for. */
  grantedTTL: Int64Text;
  /** The keys of the lease, when the call asked for them. */
  keys?: Buffer[];
  header: Header;
}

/** Changes that belong together. All changes of one transaction arrive in the same response. */
export interface WatchResponse<Event = WatchEvent> {
  header?: Header;
  watch_id?: Int64Text;
  created?: boolean;
  canceled?: boolean;
  compact_revision?: Int64Text;
  cancel_reason?: string;
  fragment?: boolean;
  /** The changes, in the order in which they happened. Empty for a progress report. */
  events?: Event[];
}

/** A watch asked for changes that were compacted. Read the keys again and watch from the revision of that response. */
export class CompactedError extends EtcdError {
  constructor(
    /** The compacted revision. Later revisions can still be read and watched. */
    readonly revision: Int64Text,
  ) {
    super(RpcCode.OutOfRange, "etcdserver: mvcc: required revision has been compacted");
    this.name = "CompactedError";
  }
}

function normalizeKv(kv: KeyValue): KeyValue {
  return {
    key: kv.key ?? Buffer.alloc(0), value: kv.value ?? Buffer.alloc(0),
    create_revision: kv.create_revision ?? "0", mod_revision: kv.mod_revision ?? "0",
    version: kv.version ?? "0", lease: kv.lease ?? "0",
  };
}

function normalizeRange(response: RangeResponse): RangeResponse {
  return { ...response, kvs: (response.kvs ?? []).map(normalizeKv), more: response.more ?? false, count: response.count ?? "0" };
}

function normalizePut(response: PutResponse): PutResponse {
  return { ...response, ...(response.prev_kv ? { prev_kv: normalizeKv(response.prev_kv) } : {}) };
}

function normalizeDelete(response: DeleteResponse): DeleteResponse {
  return { ...response, deleted: response.deleted ?? "0", prev_kvs: (response.prev_kvs ?? []).map(normalizeKv) };
}

function normalizeOp(op: ResponseOp): ResponseOp {
  if (op.response_range) return { ...op, response_range: normalizeRange(op.response_range) };
  if (op.response_put) return { ...op, response_put: normalizePut(op.response_put) };
  if (op.response_delete_range) return { ...op, response_delete_range: normalizeDelete(op.response_delete_range) };
  return op.response_txn ? { ...op, response_txn: normalizeTxn(op.response_txn) } : op;
}

function normalizeTxn(response: TxnResponse): TxnResponse {
  return { ...response, succeeded: response.succeeded ?? false, responses: (response.responses ?? []).map(normalizeOp) };
}

/**
 * A client for one etcd cluster. Create one and share it: it keeps its connections, signs in again when a token expires, and switches
 * endpoints when one fails.
 * ```ts
 * const client = new EtcdClient({ endpoints: ["http://127.0.0.1:2379"] });
 * await client.put("/app/message", "hello");
 * await client.get("/app/message", { as: "text" });
 * ```
 */
export class EtcdClient {
  /** The connections of this client. */
  readonly transport: GrpcTransport;
  /** Users, roles, and permissions. */
  readonly auth: AuthClient;
  /** The members of the cluster. */
  readonly cluster: ClusterClient;
  /** Status, snapshots, alarms, and defragmentation. */
  readonly maintenance: MaintenanceClient;

  constructor(options: ClientOptions) {
    this.transport = new GrpcTransport(options);
    this.auth = new AuthClient(this);
    this.cluster = new ClusterClient(this);
    this.maintenance = new MaintenanceClient(this);
  }

  /** Calls any unary method with its protobuf field names. The result type `T` is not checked. A read that may move to another endpoint sets `readOnly`. */
  rpc<T>(service: ServiceName, method: string, request: object = {}, options?: CallOptions, readOnly = false): Promise<T> {
    return this.transport.unary(service, method, request, options, readOnly);
  }

  /** Calls any server streaming method with its protobuf field names. The result type `T` is not checked. */
  async *readStream<T>(service: ServiceName, method: string, request: object = {},
    options: CallOptions = {}): AsyncGenerator<T> {
    const definition = rpcMethod(service, method);
    if (definition.requestStream || !definition.responseStream) throw new EtcdError(RpcCode.InvalidArgument, "Expected a server streaming method");
    const message = serialize(definition, request);
    const deadline = options.timeoutMs === undefined ? undefined : Date.now() + options.timeoutMs;
    for (let refreshed = false, delivered = false; ;) {
      const { client, metadata, token } = await this.transport.stream(service, method, options);
      const stream = client.makeServerStreamRequest(definition.path, (data: Buffer) => data,
        definition.responseDeserialize, message, metadata, deadline === undefined ? {} : { deadline });
      const abort = () => stream.cancel();
      options.signal?.addEventListener("abort", abort, { once: true });
      if (options.signal?.aborted) abort();
      try {
        for await (const value of stream) { delivered = true; yield value as T; }
        return;
      } catch (cause) {
        const error = etcdError(cause, options.signal);
        const rejected = error instanceof EtcdError && this.transport.tokenRejected(error.message, token);
        if (!rejected || refreshed || delivered) throw error;
        refreshed = true;
      } finally {
        options.signal?.removeEventListener("abort", abort);
        stream.cancel();
      }
    }
  }

  /** Opens any bidirectional stream, such as `Watch.Watch`, and returns the stream of `@grpc/grpc-js`. Cancel it after use. */
  async bidiStream<Request extends object, Response extends object>(service: ServiceName, method: string,
    options: CallOptions = {}): Promise<import("@grpc/grpc-js").ClientDuplexStream<Request, Response>> {
    const definition = rpcMethod(service, method);
    if (!definition.requestStream || !definition.responseStream) throw new EtcdError(RpcCode.InvalidArgument, "Expected a bidirectional streaming method");
    const deadline = options.timeoutMs === undefined ? undefined : Date.now() + options.timeoutMs;
    const { client, metadata, token } = await this.transport.stream(service, method, options);
    const stream = client.makeBidiStreamRequest<Request, Response>(definition.path, definition.requestSerialize,
      (data) => definition.responseDeserialize(data) as Response, metadata, deadline === undefined ? {} : { deadline });
    const abort = () => stream.cancel();
    const cleanup = () => {
      options.signal?.removeEventListener("abort", abort);
      stream.removeListener("close", cleanup);
      stream.removeListener("status", cleanup);
    };
    options.signal?.addEventListener("abort", abort, { once: true });
    stream.once("close", cleanup);
    stream.once("status", cleanup);
    stream.once("status", ({ details }) => { this.transport.tokenRejected(details, token); });
    if (options.signal?.aborted) abort();
    return stream;
  }

  /** Reads keys in parts, for ranges that are too large for one response. The server needs etcd 3.7. */
  rangeStream(key: Key, options?: RangeOptions): AsyncGenerator<{ range_response: Partial<RangeResponse> }>;
  /** @deprecated Pass the key and one options object: `rangeStream("/app/", { prefix: true })`. */
  rangeStream(request: RangeRequest, options?: CallOptions): AsyncGenerator<{ range_response: Partial<RangeResponse> }>;
  async *rangeStream(key: Key | RangeRequest, options?: RangeOptions): AsyncGenerator<{ range_response: Partial<RangeResponse> }> {
    const { request, call } = this.rangeRequest(key, options);
    for await (const chunk of this.readStream<{ range_response: Partial<RangeResponse> }>("KV", "RangeStream", request, call)) {
      const range = chunk.range_response;
      yield { ...chunk, range_response: { ...range, ...(range.kvs ? { kvs: range.kvs.map(normalizeKv) } : {}) } };
    }
  }

  private rangeRequest(key: Key | RangeRequest, options?: RangeOptions): { request: RangeRequest; call: CallOptions } {
    return typeof key === "string" || key instanceof Uint8Array ? splitReadOptions(key, options) : { request: key, call: options ?? {} };
  }

  /** Reads keys as text, and values as text, JSON, schema output, or decoded bytes. */
  range<Format extends ValueFormat>(key: Key, options: RangeOptions & FormatOption<Format>): Promise<RangeResponse<EntryOf<Format>>>;
  /** Reads one key, or many with `prefix` or `rangeEnd`. The entries in `kvs` carry the value, revisions, and lease. */
  range(key: Key, options?: RangeOptions): Promise<RangeResponse>;
  /** @deprecated Pass the key and one options object: `range("/app/", { prefix: true, limit: 10 })`. */
  range(request: RangeRequest, options?: CallOptions): Promise<RangeResponse>;
  async range(key: Key | RangeRequest, options?: RangeOptions & Partial<FormatOption<ValueFormat>>): Promise<RangeResponse<unknown>> {
    const format = options?.as;
    checkFormat(format);
    const { request, call } = this.rangeRequest(key, options);
    const response = normalizeRange(await this.rpc<RangeResponse>("KV", "Range", request, call, true));
    if (format === undefined) return response;
    return { ...response, kvs: request.keys_only ? response.kvs.map((kv) => ({ ...kv, key: kv.key.toString(), value: format === "text" ? "" : undefined }))
      : await Promise.all(response.kvs.map((kv) => decodeEntry(kv, format))) };
  }

  /** Reads a value as text, JSON, schema output, or decoded bytes. The result is undefined when the key does not exist. */
  get<Format extends ValueFormat>(key: Key, options: GetOptions & FormatOption<Format>): Promise<ValueOf<Format> | undefined>;
  /** Reads the value of a key. The result is undefined when the key does not exist. */
  get(key: Key, options?: GetOptions): Promise<Buffer | undefined>;
  async get(key: Key, options?: GetOptions): Promise<unknown> {
    return (await this.range(key, options)).kvs[0]?.value;
  }

  /** Reads every key that starts with `key` as text, with values as text, JSON, schema output, or decoded bytes. */
  getPrefix<Format extends ValueFormat>(key: Key,
    options: Omit<RangeOptions, "prefix" | "rangeEnd"> & FormatOption<Format>): Promise<RangeResponse<EntryOf<Format>>>;
  /** Reads every key that starts with `key`. An empty key reads all keys. */
  getPrefix(key: Key, options?: Omit<RangeOptions, "prefix" | "rangeEnd">): Promise<RangeResponse>;
  /** @deprecated Use one options object: `getPrefix(key, { keysOnly: true, signal })`. */
  getPrefix(key: Key, request: Omit<RangeRequest, "key" | "range_end"> | undefined, options?: CallOptions): Promise<RangeResponse>;
  getPrefix(key: Key, options?: object, call?: CallOptions): Promise<RangeResponse<unknown>> {
    return this.range(key, { ...options, ...call, prefix: true });
  }

  /** Stores a value. */
  put(key: Key, value: Key, options?: PutOptions): Promise<PutResponse>;
  /** @deprecated Use one options object: `put(key, value, { lease, previous: true, signal })`. */
  put(key: Key, value: Key, request: Omit<PutRequest, "key" | "value"> | undefined, options?: CallOptions): Promise<PutResponse>;
  async put(key: Key, value: Key, options?: object, legacyCall?: CallOptions): Promise<PutResponse> {
    const { request, call } = splitOptions(key, options, legacyCall);
    return normalizePut(await this.rpc("KV", "Put", { ...request, value: bytes(value) }, call));
  }

  /** Deletes one key, or many with `prefix` or `rangeEnd`. `deleted` in the response is the number of keys. */
  delete(key: Key, options?: DeleteOptions): Promise<DeleteResponse>;
  /** @deprecated Use one options object: `delete(key, { rangeEnd, previous: true, signal })`. */
  delete(key: Key, request: Omit<DeleteRequest, "key"> | undefined, options?: CallOptions): Promise<DeleteResponse>;
  async delete(key: Key, options?: object, legacyCall?: CallOptions): Promise<DeleteResponse> {
    const { request, call } = splitOptions(key, options, legacyCall);
    return normalizeDelete(await this.rpc("KV", "DeleteRange", request, call));
  }

  /** Deletes every key that starts with `key`, which must not be empty. */
  deletePrefix(key: Key, options?: Omit<DeleteOptions, "prefix" | "rangeEnd">): Promise<DeleteResponse>;
  /** @deprecated Use one options object: `deletePrefix(key, { previous: true, signal })`. */
  deletePrefix(key: Key, previous: boolean | undefined, options?: CallOptions): Promise<DeleteResponse>;
  deletePrefix(key: Key, options?: boolean | DeleteOptions, legacyCall?: CallOptions): Promise<DeleteResponse> {
    return this.delete(key, { ...namedOption<DeleteOptions>("previous", options, legacyCall), prefix: true });
  }

  /** Runs a transaction from a protobuf request. `transaction()` gives typed responses. */
  async txn(request: TxnRequest, options?: CallOptions): Promise<TxnResponse> {
    return normalizeTxn(await this.rpc("KV", "Txn", request, options));
  }
  /** Starts a transaction. Add `if`, `then`, and `else`, and run it with `commit()`. */
  transaction(): Transaction<[], []> { return new Transaction(this); }

  /** Removes the history before a revision. With `physical`, the call returns once the space can be reused. */
  compact(revision: Int64, options?: CallOptions & { physical?: boolean | undefined }): Promise<{ header: Header }>;
  /** @deprecated Use one options object: `compact(revision, { physical: true, signal })`. */
  compact(revision: Int64, physical: boolean | undefined, options?: CallOptions): Promise<{ header: Header }>;
  compact(revision: Int64, options?: boolean | CallOptions, legacyCall?: CallOptions): Promise<{ header: Header }> {
    const { physical = false, ...call } = namedOption<CallOptions & { physical?: boolean | undefined }>("physical", options, legacyCall);
    return this.rpc("KV", "Compact", { revision, physical }, call);
  }

  /** Creates a lease that ends after `ttl` seconds unless it is kept alive. Keys written with it are deleted when it ends. */
  grantLease(ttl: Int64, options?: CallOptions & { id?: Int64 }): Promise<Lease>;
  /** @deprecated Use one options object: `grantLease(ttl, { id, signal })`. */
  grantLease(ttl: Int64, id: Int64 | undefined, options?: CallOptions): Promise<Lease>;
  async grantLease(ttl: Int64, options?: Int64 | CallOptions, legacyCall?: CallOptions): Promise<Lease> {
    const { id = "0", ...call } = namedOption<CallOptions & { id?: Int64 }>("id", options, legacyCall);
    const requested = leaseNow();
    const response = await this.rpc<{ ID: Int64Text; TTL: Int64Text }>("Lease", "LeaseGrant", { TTL: ttl, ID: id }, call);
    return new Lease(this, response.ID, response.TTL, requested);
  }

  /** Renews a lease once and returns the seconds it has left. The result is `"0"` when the lease has ended. `lease.keepAlive()` renews it repeatedly. */
  async keepAliveOnce(id: Int64, options: CallOptions = {}): Promise<Int64Text> {
    const deadline = Date.now() + (options.timeoutMs ?? 5000);
    for (let refreshed = false; ; refreshed = true) {
      const { client, definition, metadata, token } = await this.transport.stream("Lease", "LeaseKeepAlive", options);
      const stream = client.makeBidiStreamRequest(definition.path, definition.requestSerialize, definition.responseDeserialize,
        metadata, { deadline });
      const abort = () => stream.cancel();
      options.signal?.addEventListener("abort", abort, { once: true });
      try {
        options.signal?.throwIfAborted();
        stream.write({ ID: id });
        stream.end();
        for await (const response of stream) return (response as { TTL?: Int64Text }).TTL ?? "0";
        return "0";
      } catch (cause) {
        const error = etcdError(cause, options.signal);
        if (error instanceof EtcdError && this.transport.tokenRejected(error.message, token) && !refreshed) continue;
        if (error instanceof EtcdError && (error.status === RpcCode.Unavailable || error.status === RpcCode.DeadlineExceeded)) this.transport.rotate(client);
        throw error;
      } finally {
        options.signal?.removeEventListener("abort", abort);
        stream.cancel();
      }
    }
  }

  /** Ends a lease and deletes its keys. */
  revokeLease(id: Int64, options?: CallOptions): Promise<{ header: Header }> {
    return this.rpc("Lease", "LeaseRevoke", { ID: id }, options);
  }

  /** Tells how many seconds a lease has left, and with `keys` which keys belong to it. */
  leaseTimeToLive(id: Int64, options?: CallOptions & { keys?: boolean | undefined }): Promise<LeaseStatus>;
  /** @deprecated Use one options object: `leaseTimeToLive(id, { keys: true, signal })`. */
  leaseTimeToLive(id: Int64, keys: boolean | undefined, options?: CallOptions): Promise<LeaseStatus>;
  async leaseTimeToLive(id: Int64, options?: boolean | CallOptions, legacyCall?: CallOptions): Promise<LeaseStatus> {
    const { keys = false, ...call } = namedOption<CallOptions & { keys?: boolean | undefined }>("keys", options, legacyCall);
    const result = await this.rpc<LeaseStatus>("Lease", "LeaseTimeToLive", { ID: id, keys }, call, true);
    return { ...result, ID: result.ID ?? "0", TTL: result.TTL ?? "0", grantedTTL: result.grantedTTL ?? "0",
      ...(keys ? { keys: result.keys ?? [] } : {}) };
  }

  /** Lists the IDs of all leases. */
  async listLeases(options?: CallOptions): Promise<{ header: Header; leases: Array<{ ID: Int64Text }> }> {
    const result = await this.rpc<{ header: Header; leases: Array<{ ID: Int64Text }> }>("Lease", "LeaseLeases", {}, options, true);
    return { ...result, leases: result.leases ?? [] };
  }

  /** Yields changes with keys as text, and values as text, JSON, schema output, or decoded bytes. A value that does not fit ends the watch. */
  watch<Format extends ValueFormat>(key: Key, options: WatchOptions & FormatOption<Format>): AsyncGenerator<WatchResponse<EventOf<Format>>>;
  /** Yields the changes of a key, or of many with `prefix` or `rangeEnd`, until the signal aborts. It reconnects on its own. */
  watch(key: Key, options?: WatchOptions): AsyncGenerator<WatchResponse>;
  async *watch(key: Key, options: WatchOptions & Partial<FormatOption<ValueFormat>> = {}): AsyncGenerator<WatchResponse<unknown>> {
    const { as: format, ...rest } = options;
    const closed = this.transport.closeSignal;
    const signal = AbortSignal.any(rest.signal ? [closed, rest.signal] : [closed]);
    const responses = this.watchBytes(key, { ...rest, signal });
    if (format === undefined) return yield* responses;
    checkFormat(format);
    for await (const response of responses) {
      const events: unknown[] = [];
      let failure: { error: unknown } | undefined;
      for (const event of response.events ?? []) {
        try { events.push(await decodeEvent(event, format)); } catch (error) { failure = { error }; break; }
        if (signal.aborted) break;
      }
      if (signal.aborted) return;
      // The changes before an invalid value are delivered first, so that a caller can continue after it without a gap.
      if (events.length || !failure) yield { ...response, events };
      if (failure) throw failure.error;
    }
  }

  private async *watchBytes(key: Key, options: WatchOptions & { signal: AbortSignal }): AsyncGenerator<WatchResponse> {
    const { signal } = options;
    const start = bytes(key);
    const end = options.prefix ? prefixEnd(start) : options.rangeEnd === undefined ? undefined : bytes(options.rangeEnd);
    const deadline = options.timeoutMs === undefined ? undefined : Date.now() + options.timeoutMs;
    const deadlineError = () => new EtcdError(RpcCode.DeadlineExceeded, "Watch deadline exceeded");
    let next = int64(options.startRevision);
    let backoff = 100;
    while (!signal.aborted) {
      const remaining = deadline === undefined ? undefined : deadline - Date.now();
      if (remaining !== undefined && remaining <= 0) throw deadlineError();
      let stream: import("@grpc/grpc-js").ClientDuplexStream<object, object> | undefined;
      let endpoint: import("@grpc/grpc-js").Client | undefined, token: string | undefined;
      const fragments: WatchEvent[] = [];
      try {
        const connection = await this.transport.stream("Watch", "Watch", {
          ...options, ...(remaining === undefined ? {} : { timeoutMs: remaining }),
        });
        if (signal.aborted) return;
        const { client, definition, metadata } = connection;
        endpoint = client; token = connection.token;
        const active = client.makeBidiStreamRequest(definition.path, definition.requestSerialize, definition.responseDeserialize,
          metadata, deadline === undefined ? {} : { deadline });
        stream = active;
        const abort = () => active.cancel();
        signal.addEventListener("abort", abort, { once: true });
        try {
          const filters = [...(options.filterPut ? ["NOPUT"] : []), ...(options.filterDelete ? ["NODELETE"] : [])];
          active.write({ create_request: {
            key: start, ...(end ? { range_end: end } : {}), start_revision: next.toString(),
            prev_kv: options.previous ?? false, progress_notify: options.progress ?? false, filters, fragment: true,
          } });
          for await (const raw of active) {
            if (signal.aborted) return;
            if (deadline !== undefined && Date.now() >= deadline) throw deadlineError();
            const response = raw as WatchResponse;
            if (response.canceled) {
              if (int64(response.compact_revision) > 0n) throw new CompactedError(response.compact_revision!);
              if (this.transport.tokenRejected(response.cancel_reason ?? "", token)) break;
              throw new EtcdError(RpcCode.FailedPrecondition, response.cancel_reason ?? "Watch cancelled");
            }
            if (response.created) {
              if (next === 0n) next = int64(response.header?.revision) + 1n;
              backoff = 100;
              continue;
            }
            for (const event of response.events ?? []) {
              fragments.push({ ...event, type: event.type ?? "PUT", kv: normalizeKv(event.kv),
                ...(event.prev_kv ? { prev_kv: normalizeKv(event.prev_kv) } : {}) });
            }
            if (response.fragment) continue;
            if (fragments.length) {
              const events = fragments.splice(0);
              for (const event of events) if (int64(event.kv.mod_revision) >= next) next = int64(event.kv.mod_revision) + 1n;
              yield { ...response, events };
            } else {
              const revision = int64(response.header?.revision);
              if (revision >= next) next = revision + 1n;
              yield { ...response, events: [] };
            }
          }
        } finally {
          signal.removeEventListener("abort", abort);
        }
      } catch (cause) {
        if (signal.aborted) return;
        const fromStream = !(cause instanceof EtcdError), error = etcdError(cause);
        const status = error instanceof EtcdError ? error.status : undefined;
        if (deadline !== undefined && (Date.now() >= deadline || status === RpcCode.DeadlineExceeded)) throw deadlineError();
        const message = error instanceof Error ? error.message : String(error);
        // A proxy that resets the stream shows up as CANCELLED or INTERNAL.
        const interrupted = status === RpcCode.Unavailable || fromStream && (status === RpcCode.Cancelled || status === RpcCode.Internal);
        if (!this.transport.tokenRejected(message, token) &&
          (status === undefined ? error instanceof Error && "code" in error : !interrupted)) throw error;
      } finally { stream?.cancel(); }
      if (signal.aborted) return;
      this.transport.rotate(endpoint);
      const pause = deadline === undefined ? backoff : Math.min(backoff, Math.max(0, deadline - Date.now()));
      try { await delay(pause, undefined, { signal }); }
      catch { return; }
      backoff = Math.min(backoff * 2, 5000);
    }
  }

  /** Creates a lease of `ttl` seconds and keeps it alive until `close()`. Locks and elections belong to a session. */
  session(ttl = 60, options?: CallOptions): Promise<Session> { return Session.create(this, ttl, options); }
  /** Creates a lock with this name, which is held after `lock()`. Clients with the same name wait for each other. */
  mutex(name: Key, session: Session): Mutex { return new Mutex(this, name, session); }
  /** Creates an election with this name. Of all clients that `campaign`, one becomes the leader. */
  election(name: Key, session: Session): Election { return new Election(this, name, session); }
  /** Closes the connections. Watches end, and later calls fail. */
  close(): void { this.transport.close(); }

  /** Closes the client at the end of an `await using` block. */
  async [Symbol.asyncDispose](): Promise<void> { this.close(); }
}

/**
 * Builds a transaction: `if` all comparisons hold, etcd runs the `then` operations, otherwise the `else` operations.
 * Annotate a variable as `Transaction` to assign it again while adding operations in a loop.
 */
export class Transaction<Then extends readonly RequestOp[] = RequestOp[], Else extends readonly RequestOp[] = RequestOp[]> {
  private readonly compares: Compare[] = [];
  private readonly success: RequestOp[] = [];
  private readonly failure: RequestOp[] = [];
  constructor(private readonly client: EtcdClient) {}

  /** Adds comparisons. All of them must hold for the `then` operations to run. */
  if(...comparisons: Compare[]): this { this.compares.push(...comparisons); return this; }

  /** Adds operations that run when every comparison holds. */
  then<const Operations extends readonly RequestOp[]>(...operations: Operations): Transaction<[...Then, ...Operations], Else> {
    // JavaScript calls `then` with two functions when a transaction is awaited or returned from an async function.
    if (typeof operations[0] === "function") throw new TypeError("A transaction is not a promise. Call commit() to run it");
    this.success.push(...operations);
    return this as object as Transaction<[...Then, ...Operations], Else>;
  }

  /** Adds operations that run when a comparison does not hold. */
  else<const Operations extends readonly RequestOp[]>(...operations: Operations): Transaction<Then, [...Else, ...Operations]> {
    this.failure.push(...operations);
    return this as object as Transaction<Then, [...Else, ...Operations]>;
  }

  /** Runs the transaction. Check `succeeded` first: it tells which operations the `responses` belong to. */
  commit(options?: CallOptions): Promise<TransactionResult<Then, Else>> {
    return this.client.txn({ compare: this.compares, success: this.success, failure: this.failure }, options) as
      Promise<TransactionResult<RequestOp[], RequestOp[]>> as Promise<TransactionResult<Then, Else>>;
  }
}

/** Operations for `Transaction.then` and `Transaction.else`. */
export const op: {
  /** Reads one key, or many with `prefix` or `rangeEnd`. */
  range(key: Key, options?: OperationOptions<RangeOptions>): RangeOp;
  /** @deprecated Use camelCase options: `op.range(key, { sortOrder: "DESCEND" })`. */
  range(key: Key, options: Omit<RangeRequest, "key">): RangeOp;
  /** Stores a value. */
  put(key: Key, value: Key, options?: OperationOptions<PutOptions>): PutOp;
  /** @deprecated Use camelCase options: `op.put(key, value, { previous: true })`. */
  put(key: Key, value: Key, options: Omit<PutRequest, "key" | "value">): PutOp;
  /** Deletes one key, or many with `prefix` or `rangeEnd`. */
  delete(key: Key, options?: OperationOptions<DeleteOptions>): DeleteOp;
  /** @deprecated Use camelCase options: `op.delete(key, { rangeEnd, previous: true })`. */
  delete(key: Key, options: Omit<DeleteRequest, "key">): DeleteOp;
  /** Runs a nested transaction. */
  txn(request: TxnRequest): TxnOp;
} = {
  range: (key: Key, options?: object): RangeOp => ({ request_range: splitReadOptions(key, options).request }),
  put: (key: Key, value: Key, options?: object): PutOp => ({ request_put: { ...splitOptions(key, options).request, value: bytes(value) } }),
  delete: (key: Key, options?: object): DeleteOp => ({ request_delete_range: splitOptions(key, options).request }),
  txn: (request) => ({ request_txn: request }),
};

/** The kind of value a comparison target takes: bytes for `VALUE`, a 64-bit integer for all others. */
export type CompareValue<Target extends CompareTarget> = Target extends "VALUE" | 3 ? Key : Int64;

/**
 * A condition for `Transaction.if`.
 * @param key The key to look at.
 * @param target What to compare: its `VALUE`, the revision of its last change (`MOD`) or creation (`CREATE`), its `VERSION`, or its `LEASE`. A missing key counts as 0.
 * @param result How the key compares to `value`.
 * @param value Text or bytes for `VALUE`, a 64-bit integer for the other targets.
 * @param options Applies the comparison to every key with the `prefix`, or from `key` up to `rangeEnd`.
 */
export function compare<Target extends CompareTarget>(key: Key, target: Target, result: CompareResult,
  value: NoInfer<CompareValue<Target>>, options?: { prefix?: boolean | undefined; rangeEnd?: Key | undefined }): Compare;
/** @deprecated Use an options object: `compare(key, target, result, value, { rangeEnd })`. */
export function compare<Target extends CompareTarget>(key: Key, target: Target, result: CompareResult,
  value: NoInfer<CompareValue<Target>>, rangeEnd: Key): Compare;
export function compare(key: Key, target: CompareTarget, result: CompareResult, value: Key | Int64,
  options?: Key | { prefix?: boolean | undefined; rangeEnd?: Key | undefined }): Compare {
  const field = target === "VALUE" || target === 3 ? "value" : target === "CREATE" || target === 1 ? "create_revision" :
    target === "MOD" || target === 2 ? "mod_revision" : target === "LEASE" || target === 4 ? "lease" : "version";
  const encoded = field === "value" ? bytes(value as Key) : value as Int64;
  const range = typeof options === "string" || options instanceof Uint8Array ? { rangeEnd: options } : options;
  return { ...splitReadOptions(key, range).request, ...(target === undefined ? {} : { target }), ...(result === undefined ? {} : { result }),
    [field]: encoded };
}
