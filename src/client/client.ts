import { setTimeout as delay } from "node:timers/promises";
import { prefixEnd, int64 } from "../core/bytes.js";
import { EtcdError, RpcCode } from "../core/errors.js";
import type {
  Compare, DeleteRequest, DeleteResponse, Header, Int64, KeyValue, PutRequest, PutResponse,
  RangeRequest, RangeResponse, RequestOp, TxnRequest, TxnResponse, WatchEvent,
} from "../core/messages.js";
import { method as rpcMethod, type ServiceName } from "../protocol/schema.js";
import { GrpcTransport, type CallOptions, type ClientOptions } from "./transport.js";
import { Lease } from "./lease.js";
import { Election, Mutex, Session } from "./concurrency.js";
import { AuthClient, ClusterClient, MaintenanceClient } from "./admin.js";

export type Key = string | Uint8Array;
export function bytes(value: Key): Buffer { return typeof value === "string" ? Buffer.from(value) : Buffer.from(value); }

export interface WatchOptions extends CallOptions {
  rangeEnd?: Key;
  prefix?: boolean;
  startRevision?: Int64;
  previous?: boolean;
  progress?: boolean;
  filterPut?: boolean;
  filterDelete?: boolean;
}

export interface WatchResponse {
  header?: Header;
  watch_id?: string;
  created?: boolean;
  canceled?: boolean;
  compact_revision?: string;
  cancel_reason?: string;
  fragment?: boolean;
  events?: WatchEvent[];
}

export class CompactedError extends EtcdError {
  constructor(readonly revision: string) {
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

function normalizeTxn(response: TxnResponse): TxnResponse {
  return { ...response, succeeded: response.succeeded ?? false, responses: (response.responses ?? []).map((op) => ({
    ...op,
    ...(op.response_range ? { response_range: normalizeRange(op.response_range) } : {}),
    ...(op.response_put ? { response_put: normalizePut(op.response_put) } : {}),
    ...(op.response_delete_range ? { response_delete_range: normalizeDelete(op.response_delete_range) } : {}),
    ...(op.response_txn ? { response_txn: normalizeTxn(op.response_txn) } : {}),
  })) };
}

export class EtcdClient {
  readonly transport: GrpcTransport;
  readonly auth: AuthClient;
  readonly cluster: ClusterClient;
  readonly maintenance: MaintenanceClient;

  constructor(options: ClientOptions) {
    this.transport = new GrpcTransport(options);
    this.auth = new AuthClient(this);
    this.cluster = new ClusterClient(this);
    this.maintenance = new MaintenanceClient(this);
  }

  rpc<T>(service: ServiceName, method: string, request: object = {}, options?: CallOptions, readOnly = false): Promise<T> {
    return this.transport.unary(service, method, request, options, readOnly);
  }

  async *readStream<T>(service: ServiceName, method: string, request: object = {},
    options: CallOptions = {}): AsyncGenerator<T> {
    const { client, definition, metadata } = await this.transport.stream(service, method, options);
    if (definition.requestStream || !definition.responseStream) throw new Error("Expected a server streaming method");
    const stream = client.makeServerStreamRequest(definition.path, definition.requestSerialize,
      definition.responseDeserialize, request, metadata,
      options.timeoutMs === undefined ? {} : { deadline: Date.now() + options.timeoutMs });
    const abort = () => stream.cancel();
    options.signal?.addEventListener("abort", abort, { once: true });
    if (options.signal?.aborted) abort();
    try {
      for await (const value of stream) yield value as T;
    } catch (error) {
      if (typeof error === "object" && error !== null && "code" in error && typeof error.code === "number") {
        throw new EtcdError(error.code, "details" in error && typeof error.details === "string" ? error.details : String(error));
      }
      throw error;
    } finally {
      options.signal?.removeEventListener("abort", abort);
      stream.cancel();
    }
  }

  async bidiStream<Request extends object, Response extends object>(service: ServiceName, method: string,
    options: CallOptions = {}): Promise<import("@grpc/grpc-js").ClientDuplexStream<Request, Response>> {
    const definition = rpcMethod(service, method);
    if (!definition.requestStream || !definition.responseStream) throw new Error("Expected a bidirectional streaming method");
    const deadline = options.timeoutMs === undefined ? undefined : Date.now() + options.timeoutMs;
    const { client, metadata } = await this.transport.stream(service, method, options);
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
    if (options.signal?.aborted) abort();
    return stream;
  }

  async *rangeStream(request: RangeRequest, options?: CallOptions): AsyncGenerator<{ range_response: Partial<RangeResponse> }> {
    for await (const chunk of this.readStream<{ range_response: Partial<RangeResponse> }>("KV", "RangeStream", request, options)) {
      const range = chunk.range_response;
      yield { ...chunk, range_response: { ...range, ...(range.kvs ? { kvs: range.kvs.map(normalizeKv) } : {}) } };
    }
  }

  async range(request: RangeRequest, options?: CallOptions): Promise<RangeResponse> {
    return normalizeRange(await this.rpc<RangeResponse>("KV", "Range", request, options, true));
  }

  async get(key: Key, options?: CallOptions): Promise<Buffer | undefined> {
    return (await this.range({ key: bytes(key) }, options)).kvs[0]?.value;
  }

  getPrefix(key: Key, request: Omit<RangeRequest, "key" | "range_end"> = {}, options?: CallOptions): Promise<RangeResponse> {
    const start = bytes(key);
    return this.range({ ...request, key: start, range_end: prefixEnd(start) }, options);
  }

  async put(key: Key, value: Key, request: Omit<PutRequest, "key" | "value"> = {}, options?: CallOptions): Promise<PutResponse> {
    return normalizePut(await this.rpc("KV", "Put", { ...request, key: bytes(key), value: bytes(value) }, options));
  }

  async delete(key: Key, request: Omit<DeleteRequest, "key"> = {}, options?: CallOptions): Promise<DeleteResponse> {
    return normalizeDelete(await this.rpc("KV", "DeleteRange", { ...request, key: bytes(key) }, options));
  }

  deletePrefix(key: Key, previous = false, options?: CallOptions): Promise<DeleteResponse> {
    const start = bytes(key);
    return this.delete(start, { range_end: prefixEnd(start), prev_kv: previous }, options);
  }

  async txn(request: TxnRequest, options?: CallOptions): Promise<TxnResponse> {
    return normalizeTxn(await this.rpc("KV", "Txn", request, options));
  }
  transaction(): Transaction { return new Transaction(this); }
  compact(revision: Int64, physical = false, options?: CallOptions): Promise<{ header: Header }> {
    return this.rpc("KV", "Compact", { revision, physical }, options);
  }

  async grantLease(ttl: Int64, id: Int64 = "0", options?: CallOptions): Promise<Lease> {
    const response = await this.rpc<{ ID: string; TTL: string }>("Lease", "LeaseGrant", { TTL: ttl, ID: id }, options);
    return new Lease(this, response.ID, response.TTL);
  }

  async keepAliveOnce(id: Int64, options: CallOptions = {}): Promise<string> {
    const deadline = Date.now() + (options.timeoutMs ?? 5000);
    const { client, definition, metadata } = await this.transport.stream("Lease", "LeaseKeepAlive", options);
    const stream = client.makeBidiStreamRequest(definition.path, definition.requestSerialize, definition.responseDeserialize,
      metadata, { deadline });
    const abort = () => stream.cancel();
    options.signal?.addEventListener("abort", abort, { once: true });
    try {
      if (options.signal?.aborted) { stream.cancel(); throw new EtcdError(RpcCode.Cancelled, "Request cancelled"); }
      stream.write({ ID: id });
      stream.end();
      for await (const response of stream) return (response as { TTL?: string }).TTL ?? "0";
      return "0";
    } finally {
      options.signal?.removeEventListener("abort", abort);
      stream.cancel();
    }
  }

  revokeLease(id: Int64, options?: CallOptions): Promise<{ header: Header }> {
    return this.rpc("Lease", "LeaseRevoke", { ID: id }, options);
  }

  async leaseTimeToLive(id: Int64, keys = false, options?: CallOptions): Promise<{
    ID: string; TTL: string; grantedTTL: string; keys?: Buffer[]; header: Header;
  }> {
    const result = await this.rpc<{ ID: string; TTL: string; grantedTTL: string; keys?: Buffer[]; header: Header }>(
      "Lease", "LeaseTimeToLive", { ID: id, keys }, options, true);
    return { ...result, ID: result.ID ?? "0", TTL: result.TTL ?? "0", grantedTTL: result.grantedTTL ?? "0",
      ...(keys ? { keys: result.keys ?? [] } : {}) };
  }

  async listLeases(options?: CallOptions): Promise<{ header: Header; leases: Array<{ ID: string }> }> {
    const result = await this.rpc<{ header: Header; leases: Array<{ ID: string }> }>("Lease", "LeaseLeases", {}, options, true);
    return { ...result, leases: result.leases ?? [] };
  }

  async *watch(key: Key, options: WatchOptions = {}): AsyncGenerator<WatchResponse> {
    const start = bytes(key);
    const end = options.prefix ? prefixEnd(start) : options.rangeEnd === undefined ? undefined : bytes(options.rangeEnd);
    const deadline = options.timeoutMs === undefined ? undefined : Date.now() + options.timeoutMs;
    const deadlineError = () => new EtcdError(RpcCode.DeadlineExceeded, "Watch deadline exceeded");
    let next = int64(options.startRevision);
    let backoff = 100;
    while (!this.transport.isClosed && !options.signal?.aborted) {
      const remaining = deadline === undefined ? undefined : deadline - Date.now();
      if (remaining !== undefined && remaining <= 0) throw deadlineError();
      let stream: import("@grpc/grpc-js").ClientDuplexStream<object, object> | undefined;
      const fragments: WatchEvent[] = [];
      try {
        const connection = await this.transport.stream("Watch", "Watch", {
          ...options, ...(remaining === undefined ? {} : { timeoutMs: remaining }),
        });
        const { client, definition, metadata } = connection;
        const active = client.makeBidiStreamRequest(definition.path, definition.requestSerialize, definition.responseDeserialize,
          metadata, deadline === undefined ? {} : { deadline });
        stream = active;
        const abort = () => active.cancel();
        options.signal?.addEventListener("abort", abort, { once: true });
        try {
          if (options.signal?.aborted) return;
          const filters = [...(options.filterPut ? ["NOPUT"] : []), ...(options.filterDelete ? ["NODELETE"] : [])];
          active.write({ create_request: {
            key: start, ...(end ? { range_end: end } : {}), start_revision: next.toString(),
            prev_kv: options.previous ?? false, progress_notify: options.progress ?? false, filters, fragment: true,
          } });
          for await (const raw of active) {
            if (deadline !== undefined && Date.now() >= deadline) throw deadlineError();
            const response = raw as WatchResponse;
            if (response.canceled) {
              if (int64(response.compact_revision) > 0n) throw new CompactedError(response.compact_revision!);
              if (/invalid auth token|revision in header is old|revision of auth store is old/i.test(response.cancel_reason ?? "")) {
                this.transport.invalidateToken();
                break;
              }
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
          options.signal?.removeEventListener("abort", abort);
        }
      } catch (error) {
        if (options.signal?.aborted || this.transport.isClosed) return;
        if (deadline !== undefined && (Date.now() >= deadline ||
          typeof error === "object" && error !== null && "code" in error && error.code === RpcCode.DeadlineExceeded)) {
          throw deadlineError();
        }
        const message = error instanceof Error ? error.message : String(error);
        if (/invalid auth token|revision in header is old|revision of auth store is old/i.test(message)) this.transport.invalidateToken();
        else if (error instanceof CompactedError || error instanceof EtcdError && error.code !== RpcCode.Unavailable) throw error;
        else if (typeof error === "object" && error !== null && "code" in error &&
          Number(error.code) !== RpcCode.Unavailable && Number(error.code) !== RpcCode.Cancelled) throw error;
      } finally { stream?.cancel(); }
      if (options.signal?.aborted || this.transport.isClosed) return;
      this.transport.rotate();
      const pause = deadline === undefined ? backoff : Math.min(backoff, Math.max(0, deadline - Date.now()));
      try { await delay(pause, undefined, options.signal ? { signal: options.signal } : {}); }
      catch { return; }
      backoff = Math.min(backoff * 2, 5000);
    }
  }

  session(ttl = 60): Promise<Session> { return Session.create(this, ttl); }
  mutex(name: Key, session: Session): Mutex { return new Mutex(this, name, session); }
  election(name: Key, session: Session): Election { return new Election(this, name, session); }
  close(): void { this.transport.close(); }
}

export class Transaction {
  private readonly compares: Compare[] = [];
  private readonly success: RequestOp[] = [];
  private readonly failure: RequestOp[] = [];
  constructor(private readonly client: EtcdClient) {}
  if(...comparisons: Compare[]): this { this.compares.push(...comparisons); return this; }
  then(...operations: RequestOp[]): this { this.success.push(...operations); return this; }
  else(...operations: RequestOp[]): this { this.failure.push(...operations); return this; }
  commit(options?: CallOptions): Promise<TxnResponse> {
    return this.client.txn({ compare: this.compares, success: this.success, failure: this.failure }, options);
  }
}

export const op = {
  range: (key: Key, options: Omit<RangeRequest, "key"> = {}): RequestOp => ({ request_range: { ...options, key: bytes(key) } }),
  put: (key: Key, value: Key, options: Omit<PutRequest, "key" | "value"> = {}): RequestOp =>
    ({ request_put: { ...options, key: bytes(key), value: bytes(value) } }),
  delete: (key: Key, options: Omit<DeleteRequest, "key"> = {}): RequestOp => ({ request_delete_range: { ...options, key: bytes(key) } }),
  txn: (request: TxnRequest): RequestOp => ({ request_txn: request }),
};

export function compare(key: Key, target: Compare["target"], result: Compare["result"], value: Int64 | Key, rangeEnd?: Key): Compare {
  const field = target === "VALUE" || target === 3 ? "value" : target === "CREATE" || target === 1 ? "create_revision" :
    target === "MOD" || target === 2 ? "mod_revision" : target === "LEASE" || target === 4 ? "lease" : "version";
  const encoded = field === "value" ? bytes(value as Key) : value as Int64;
  return { key: bytes(key), ...(target === undefined ? {} : { target }), ...(result === undefined ? {} : { result }),
    [field]: encoded, ...(rangeEnd === undefined ? {} : { range_end: bytes(rangeEnd) }) };
}
