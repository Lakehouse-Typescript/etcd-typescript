import * as grpc from "@grpc/grpc-js";
import { EtcdError, RpcCode } from "../core/errors.js";
import { method, type ServiceName } from "../protocol/schema.js";
import { endpoint, type ClientTls } from "./endpoint.js";

export interface ClientOptions {
  endpoints: readonly string[];
  tls?: ClientTls;
  username?: string;
  password?: string;
  token?: string;
  timeoutMs?: number;
  connectTimeoutMs?: number;
  channelOptions?: Partial<grpc.ChannelOptions>;
}

export interface CallOptions { signal?: AbortSignal; timeoutMs?: number }

function asError(error: grpc.ServiceError): EtcdError {
  return new EtcdError(error.code, error.details || error.message);
}

export class GrpcTransport {
  private readonly clients: grpc.Client[];
  private readonly timeoutMs: number;
  private readonly connectTimeoutMs: number;
  private current = 0;
  private token: string | undefined;
  private login: Promise<string> | undefined;
  private closed = false;

  constructor(private readonly options: ClientOptions) {
    if (!options.endpoints.length) throw new Error("At least one etcd endpoint is required");
    if ((options.username === undefined) !== (options.password === undefined)) throw new Error("Both username and password are required");
    if (options.token !== undefined && options.username !== undefined) throw new Error("Choose a token or a username and password");
    this.token = options.token;
    this.timeoutMs = options.timeoutMs ?? 5000;
    this.connectTimeoutMs = options.connectTimeoutMs ?? 1000;
    if (this.timeoutMs <= 0 || this.connectTimeoutMs <= 0) throw new Error("Timeouts must be positive");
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
    if (this.closed) throw new EtcdError(RpcCode.Unavailable, "etcd client is closed");
    let last: Error | undefined;
    let offset = 0;
    while (Date.now() < deadline) {
      if (this.closed) throw new EtcdError(RpcCode.Unavailable, "etcd client is closed");
      if (signal?.aborted) throw new EtcdError(RpcCode.Cancelled, "Request cancelled");
      const index = (this.current + offset++) % this.clients.length;
      const client = this.clients[index]!;
      const remaining = deadline - Date.now();
      const waitMs = this.clients.length > 1
        ? Math.min(this.connectTimeoutMs, Math.max(1, Math.ceil(remaining / this.clients.length)))
        : this.connectTimeoutMs;
      try {
        await new Promise<void>((resolve, reject) => {
          const abort = () => reject(new EtcdError(RpcCode.Cancelled, "Request cancelled"));
          signal?.addEventListener("abort", abort, { once: true });
          client.waitForReady(Math.min(deadline, Date.now() + waitMs), (error) => {
            signal?.removeEventListener("abort", abort);
            if (error) reject(error); else resolve();
          });
        });
        this.current = index;
        return client;
      } catch (error) {
        if (signal?.aborted) throw new EtcdError(RpcCode.Cancelled, "Request cancelled");
        last = error as Error;
      }
    }
    throw new EtcdError(RpcCode.Unavailable, last?.message ?? "No etcd endpoint is ready");
  }

  private metadata(token?: string): grpc.Metadata {
    const metadata = new grpc.Metadata();
    if (token) metadata.set("token", token);
    return metadata;
  }

  private dispatch<T>(client: grpc.Client, service: ServiceName, name: string, request: object,
    token: string | undefined, deadline: number, signal?: AbortSignal): Promise<T> {
    const definition = method(service, name);
    if (definition.requestStream || definition.responseStream) throw new Error("Expected a unary method");
    if (signal?.aborted) return Promise.reject(new EtcdError(RpcCode.Cancelled, "Request cancelled"));
    return new Promise<T>((resolve, reject) => {
      const call = client.makeUnaryRequest(definition.path, definition.requestSerialize, definition.responseDeserialize,
        request, this.metadata(token), { deadline }, (error, value) => {
          signal?.removeEventListener("abort", abort);
          if (error) reject(asError(error)); else resolve(value as T);
        });
      const abort = () => call.cancel();
      signal?.addEventListener("abort", abort, { once: true });
    });
  }

  private async authenticate(client: grpc.Client, deadline: number, signal?: AbortSignal): Promise<string | undefined> {
    if (this.token) return this.token;
    if (this.options.username === undefined) return undefined;
    if (!this.login) {
      this.login = this.dispatch<{ token: string }>(client, "Auth", "Authenticate", {
        name: this.options.username, password: this.options.password,
      }, undefined, deadline, signal).then((response) => {
        this.token = response.token;
        return response.token;
      }).finally(() => { this.login = undefined; });
    }
    return this.login;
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
      try {
        const token = service === "Auth" && name === "Authenticate" ? undefined : await this.authenticate(client, attemptDeadline, options.signal);
        return await this.dispatch<T>(client, service, name, request, token, attemptDeadline, options.signal);
      }
      catch (error) {
        if (error instanceof EtcdError && this.options.username !== undefined && this.token && !refreshed &&
          /invalid auth token|revision in header is old|revision of auth store is old/i.test(error.message)) {
          this.token = undefined;
          refreshed = true;
          continue;
        }
        if (readOnly && error instanceof EtcdError &&
          (error.code === RpcCode.Unavailable || error.code === RpcCode.DeadlineExceeded) &&
          ++attempts < this.clients.length && Date.now() < deadline && !options.signal?.aborted) {
          this.current = (this.current + 1) % this.clients.length;
          continue;
        }
        throw error;
      }
    }
  }

  async stream(service: ServiceName, name: string, options: CallOptions = {}): Promise<{
    client: grpc.Client; definition: grpc.MethodDefinition<object, object>; metadata: grpc.Metadata;
  }> {
    const deadline = Date.now() + (options.timeoutMs ?? this.timeoutMs);
    const client = await this.ready(deadline, options.signal);
    const token = await this.authenticate(client, deadline, options.signal);
    return { client, definition: method(service, name), metadata: this.metadata(token) };
  }

  rotate(): void { this.current = (this.current + 1) % this.clients.length; }
  invalidateToken(): void { this.token = undefined; }
  get isClosed(): boolean { return this.closed; }
  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.token = undefined;
    for (const client of this.clients) client.close();
  }
}
