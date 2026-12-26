import * as grpc from "@grpc/grpc-js";
import { etcdError, EtcdError, RpcCode } from "../core/errors.js";
import { method, type ServiceName } from "../protocol/schema.js";
import { endpoint, type ClientTls } from "./endpoint.js";

/** Options of `new EtcdClient()`. */
export interface ClientOptions {
  /** The client URLs of the cluster, such as `http://127.0.0.1:2379`. The client uses one at a time and moves on when it fails. */
  endpoints: readonly string[];
  /** Certificates for `https` endpoints. Leave it out to trust the certificate authorities of Node.js. */
  tls?: ClientTls | undefined;
  /** Signs in with this user. Needs `password`. */
  username?: string | undefined;
  /** The password of `username`. */
  password?: string | undefined;
  /** A token to send instead of signing in with a user name. */
  token?: string | undefined;
  /** Milliseconds that a call may take, connecting included. Default: 5000. */
  timeoutMs?: number | undefined;
  /** Milliseconds to wait for a connection to one endpoint before trying the next. With several endpoints a read also moves on when it has no answer by then. Default: 1000. */
  connectTimeoutMs?: number | undefined;
  /** Settings for the channels of `@grpc/grpc-js`, such as `grpc.keepalive_time_ms`. */
  channelOptions?: Partial<grpc.ChannelOptions> | undefined;
}

/** Options that every call accepts. */
export interface CallOptions {
  /** Cancels the call. The error has the code `CANCELLED`, and `cause` is the reason of the signal. */
  signal?: AbortSignal | undefined;
  /** Milliseconds until the call fails with `DEADLINE_EXCEEDED`, or with `UNAVAILABLE` when no endpoint could be reached. Default: `timeoutMs` of the client. Watches and locks wait without a limit. */
  timeoutMs?: number | undefined;
}

/** What etcd answers when a new sign-in helps. */
const REJECTED_TOKEN = /invalid auth token|revision in header is old|revision of auth store is old/i;

/** Waits for work that several calls share. A caller that gives up does not end it for the others. */
function shared<T>(work: Promise<T>, deadline: number, signal?: AbortSignal): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => reject(new EtcdError(RpcCode.DeadlineExceeded, "Deadline exceeded while signing in")),
      Math.min(2_147_483_647, Math.max(0, deadline - Date.now())));
    const abort = () => reject(signal?.reason);
    if (signal?.aborted) abort(); else signal?.addEventListener("abort", abort, { once: true });
    work.then(resolve, reject).finally(() => { clearTimeout(timer); signal?.removeEventListener("abort", abort); });
  });
}

/** Encodes a request here, because gRPC reports a wrong option as an internal error. */
export function serialize(definition: grpc.MethodDefinition<object, object>, request: object): Buffer {
  try { return definition.requestSerialize(request); }
  catch (cause) { throw new EtcdError(RpcCode.InvalidArgument, cause instanceof Error ? cause.message : String(cause), { cause }); }
}

export class GrpcTransport {
  private readonly clients: grpc.Client[];
  private readonly timeoutMs: number;
  private readonly connectTimeoutMs: number;
  private current = 0;
  private token: string | undefined;
  /** The sign-ins that are under way, one for each endpoint at most. */
  private readonly logins = new Map<grpc.Client, Promise<string>>();
  private readonly shutdown = new AbortController();

  constructor(private readonly options: ClientOptions) {
    if (!options.endpoints.length) throw new EtcdError(RpcCode.InvalidArgument, "At least one etcd endpoint is required");
    if ((options.username === undefined) !== (options.password === undefined)) throw new EtcdError(RpcCode.InvalidArgument, "Both username and password are required");
    if (options.token !== undefined && options.username !== undefined) throw new EtcdError(RpcCode.InvalidArgument, "Choose a token or a username and password");
    this.token = options.token;
    this.timeoutMs = options.timeoutMs ?? 5000;
    this.connectTimeoutMs = options.connectTimeoutMs ?? 1000;
    if (this.timeoutMs <= 0 || this.connectTimeoutMs <= 0) throw new EtcdError(RpcCode.InvalidArgument, "Timeouts must be positive");
    this.clients = options.endpoints.map((value) => {
      const e = endpoint(value, options.tls);
      return new grpc.Client(e.address, e.credentials, {
        "grpc.max_receive_message_length": 2_147_483_647,
        "grpc.max_send_message_length": 2_147_483_647,
        ...(e.serverName ? { "grpc.ssl_target_name_override": e.serverName } : {}),
        ...options.channelOptions,
      });
    });
  }

  private async ready(deadline: number, signal?: AbortSignal): Promise<grpc.Client> {
    const started = Date.now();
    if (this.isClosed) throw new EtcdError(RpcCode.Unavailable, "etcd client is closed");
    let last: Error | undefined;
    let offset = 0;
    while (Date.now() < deadline) {
      if (this.isClosed) throw new EtcdError(RpcCode.Unavailable, "etcd client is closed");
      if (signal?.aborted) throw etcdError(undefined, signal);
      const index = (this.current + offset++) % this.clients.length;
      const client = this.clients[index]!;
      const remaining = deadline - Date.now();
      const waitMs = this.clients.length > 1
        ? Math.min(this.connectTimeoutMs, Math.max(1, Math.ceil(remaining / this.clients.length)))
        : this.connectTimeoutMs;
      try {
        await new Promise<void>((resolve, reject) => {
          const abort = () => reject(signal?.reason);
          signal?.addEventListener("abort", abort, { once: true });
          client.waitForReady(Math.min(deadline, Date.now() + waitMs), (error) => {
            signal?.removeEventListener("abort", abort);
            if (error) reject(error); else resolve();
          });
        });
        this.current = index;
        return client;
      } catch (error) {
        if (signal?.aborted) throw etcdError(error, signal);
        last = error as Error;
      }
    }
    throw new EtcdError(RpcCode.Unavailable, `No etcd endpoint could be reached within ${Date.now() - started} ms: ${this.options.endpoints.join(", ")}`,
      { cause: last });
  }

  private metadata(token?: string): grpc.Metadata {
    const metadata = new grpc.Metadata();
    if (token) metadata.set("token", token);
    return metadata;
  }

  private dispatch<T>(client: grpc.Client, service: ServiceName, name: string, request: object,
    token: string | undefined, deadline: number, signal?: AbortSignal): Promise<T> {
    const definition = method(service, name);
    if (definition.requestStream || definition.responseStream) throw new EtcdError(RpcCode.InvalidArgument, "Expected a unary method");
    if (signal?.aborted) return Promise.reject(signal.reason);
    const message = serialize(definition, request);
    return new Promise<T>((resolve, reject) => {
      const call = client.makeUnaryRequest(definition.path, (data: Buffer) => data, definition.responseDeserialize,
        message, this.metadata(token), { deadline }, (error, value) => {
          signal?.removeEventListener("abort", abort);
          if (error) reject(error); else resolve(value as T);
        });
      const abort = () => call.cancel();
      signal?.addEventListener("abort", abort, { once: true });
    });
  }

  private async authenticate(client: grpc.Client, deadline: number, signal?: AbortSignal): Promise<string | undefined> {
    if (this.token) return this.token;
    if (this.options.username === undefined) return undefined;
    let login = this.logins.get(client);
    if (!login) {
      login = this.dispatch<{ token: string }>(client, "Auth", "Authenticate", {
        name: this.options.username, password: this.options.password,
      }, undefined, Date.now() + this.timeoutMs).then(({ token }) => {
        if (!this.isClosed) this.token = token;
        return token;
      }).finally(() => { this.logins.delete(client); });
      this.logins.set(client, login);
    }
    return shared(login, deadline, signal);
  }

  /**
   * Whether a call that failed with this message can succeed after a new sign-in. The token that it used is then forgotten,
   * unless another call has replaced it already.
   */
  tokenRejected(message: string, used: string | undefined): boolean {
    if (this.options.username === undefined || !used || !REJECTED_TOKEN.test(message)) return false;
    if (this.token === used) this.token = undefined;
    return true;
  }

  async unary<T>(service: ServiceName, name: string, request: object, options: CallOptions = {}, readOnly = false): Promise<T> {
    const deadline = Date.now() + (options.timeoutMs ?? this.timeoutMs);
    let attempts = 0, refreshed = false;
    while (true) {
      const client = await this.ready(deadline, options.signal);
      const remaining = deadline - Date.now();
      const attemptDeadline = readOnly && this.clients.length > 1 && attempts < this.clients.length - 1
        ? Math.min(deadline, Date.now() + Math.max(1, Math.min(this.connectTimeoutMs,
          Math.ceil(remaining / Math.max(1, this.clients.length - attempts))))) : deadline;
      let token: string | undefined;
      try {
        token = service === "Auth" && name === "Authenticate" ? undefined : await this.authenticate(client, attemptDeadline, options.signal);
        return await this.dispatch<T>(client, service, name, request, token, attemptDeadline, options.signal);
      }
      catch (cause) {
        const error = etcdError(cause, options.signal);
        if (!(error instanceof EtcdError)) throw error;
        if (this.tokenRejected(error.message, token) && !refreshed) { refreshed = true; continue; }
        if (error.status !== RpcCode.Unavailable && error.status !== RpcCode.DeadlineExceeded || options.signal?.aborted) throw error;
        // The next call tries another endpoint. This one can do so only when etcd cannot have changed anything.
        this.rotate(client);
        if (!readOnly || ++attempts >= this.clients.length || Date.now() >= deadline) throw error;
      }
    }
  }

  async stream(service: ServiceName, name: string, options: CallOptions = {}): Promise<{
    client: grpc.Client; definition: grpc.MethodDefinition<object, object>; metadata: grpc.Metadata; token: string | undefined;
  }> {
    const deadline = Date.now() + (options.timeoutMs ?? this.timeoutMs);
    const client = await this.ready(deadline, options.signal);
    let token: string | undefined;
    try { token = await this.authenticate(client, deadline, options.signal); } catch (cause) { throw etcdError(cause, options.signal); }
    return { client, definition: method(service, name), metadata: this.metadata(token), token };
  }

  /** The endpoint that the next call begins with. */
  get endpoint(): grpc.Client | undefined { return this.clients[this.current]; }

  /** Lets the next call begin with another endpoint than this one. Several calls that fail together move on only once. */
  rotate(failed: grpc.Client | undefined): void {
    if (failed === undefined || this.clients[this.current] === failed) this.current = (this.current + 1) % this.clients.length;
  }
  get isClosed(): boolean { return this.shutdown.signal.aborted; }
  /** Stop background work even when gRPC keeps an existing channel alive. */
  get closeSignal(): AbortSignal { return this.shutdown.signal; }
  close(): void {
    if (this.isClosed) return;
    this.shutdown.abort();
    this.token = undefined;
    for (const client of this.clients) client.close();
  }
}
