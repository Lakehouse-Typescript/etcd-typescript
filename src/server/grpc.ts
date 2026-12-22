import * as grpc from "@grpc/grpc-js";
import { EventEmitter, once } from "node:events";
import * as http from "node:http";
import * as net from "node:net";
import { Duplex } from "node:stream";
import * as tls from "node:tls";
import { int64 } from "../core/bytes.js";
import { EtcdError, RpcCode } from "../core/errors.js";
import { validateRange } from "../core/mvcc.js";
import { healthService, jsonResponse, method, services, serviceNames } from "../protocol/schema.js";
import { unixAddress } from "../protocol/address.js";
import { acceptCertificate, type CertificateRestrictions } from "../core/revocation.js";
import type { TlsPolicy } from "../core/tls-policy.js";
import type { RpcContext, RpcRouter, Wire } from "./rpc.js";
import { Gateway, type GatewayAccessOptions } from "./gateway.js";
import { attachHttp2Gateway } from "./http2-gateway.js";
import { snapshotChunks } from "./snapshot.js";
import { streamError, WatchStream } from "./watch.js";
import type { GrpcObservation } from "./metrics.js";
import { ClientReadiness } from "./readiness.js";
import { listenTcp } from "../core/listener.js";
import { enforceKeepalive } from "./keepalive.js";

export interface ClientTlsOptions extends CertificateRestrictions, TlsPolicy {
  cert: Buffer;
  key: Buffer;
  ca?: Buffer;
  requireClientCertificate?: boolean;
  certificateAuth?: boolean;
  crlFile?: string;
}

type Surface = grpc.ServerUnaryCall<Wire, Wire> | grpc.ServerWritableStream<Wire, Wire> |
  grpc.ServerDuplexStream<Wire, Wire>;

function contextFor(call: Surface, certificateAuth: boolean, router: RpcRouter, streaming = false): RpcContext {
  const controller = new AbortController();
  const requireLeader = call.metadata.get("hasleader")[0] === "true";
  let timer: NodeJS.Timeout | undefined;
  const abort = () => { controller.abort(); if (timer) clearInterval(timer); };
  const events: EventEmitter = call;
  events.once("cancelled", abort);
  events.once("close", abort);
  if (call.cancelled) abort();
  if (streaming && requireLeader && !call.cancelled) {
    let missing = 0;
    timer = setInterval(() => {
      missing = router.raft.leaderId ? 0 : missing + 1;
      if (missing >= 3) {
        abort();
        call.emit("error", streamError(new EtcdError(RpcCode.Unavailable, "etcdserver: no leader")));
      }
    }, router.raft.electionTimeoutMs);
    timer.unref();
  }
  const token = call.metadata.get("token")[0] ?? call.metadata.get("authorization")[0];
  const name = certificateAuth ? call.getAuthContext().sslPeerCertificate?.subject?.CN : undefined;
  return { signal: controller.signal, ...(requireLeader ? { requireLeader } : {}), ...(typeof token === "string" ? { token } : {}),
    ...(typeof name === "string" ? { certificateName: name } : {}) };
}

async function write(call: grpc.ServerWritableStream<Wire, Wire> | grpc.ServerDuplexStream<Wire, Wire>,
  value: Wire, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted || call.cancelled) return;
  if (!call.write(value)) await once(call, "drain", signal ? { signal } : undefined);
}

function fail(call: grpc.ServerWritableStream<Wire, Wire> | grpc.ServerDuplexStream<Wire, Wire>,
  error: unknown): void {
  if (!call.cancelled) call.emit("error", streamError(error));
}

function errorCode(error: unknown): number {
  return typeof error === "object" && error !== null && "code" in error && typeof error.code === "number" ? error.code : 2;
}

function replayConnection(socket: net.Socket, prefix: Buffer): Duplex {
  const connection = new Duplex({
    read() { socket.resume(); },
    write(chunk, encoding, done) { socket.write(chunk, encoding, done); },
    final(done) { socket.end(done); },
    destroy(error, done) { socket.destroy(); done(error); },
  });
  connection.push(prefix);
  socket.on("data", (data: Buffer) => { if (!connection.push(data)) socket.pause(); });
  socket.once("end", () => connection.push(null));
  socket.once("error", (error) => connection.destroy(error));
  socket.once("close", () => connection.destroy());
  for (const field of ["remoteAddress", "remotePort", "localAddress", "localPort"] as const) {
    Object.defineProperty(connection, field, { get: () => socket[field] });
  }
  return connection;
}

function observeCall(call: Surface, router: RpcRouter, definition: grpc.MethodDefinition<object, object>): GrpcObservation {
  const observation = router.metrics.grpc(definition.path, definition.requestStream, definition.responseStream);
  if (!definition.requestStream) observation.received();
  const events: EventEmitter = call;
  events.once("cancelled", () => observation.finish(1));
  if (definition.responseStream) {
    const stream = call as grpc.ServerWritableStream<Wire, Wire> | grpc.ServerDuplexStream<Wire, Wire>;
    const write = stream.write;
    Object.defineProperty(stream, "write", { configurable: true, value: function (this: typeof stream, ...args: unknown[]) {
      observation.sent();
      return Reflect.apply(write, this, args);
    } });
    stream.once("error", (error: unknown) => observation.finish(errorCode(error)));
    stream.once("finish", () => observation.finish(0));
  }
  return observation;
}

export class GrpcServer {
  private readonly server: grpc.Server;
  private readonly healthWatches = new Set<grpc.ServerWritableStream<Wire, Wire>>();
  private readonly unsubscribeHealth: () => void;
  private readonly injector: ReturnType<grpc.Server["createConnectionInjector"]>;
  private readonly gateway: Gateway;
  private readonly http: http.Server;
  private readonly listeners: net.Server[] = [];
  private readonly sockets = new Set<net.Socket>();
  private readonly httpSockets = new Map<net.Socket, number>();
  private shuttingDown = false;
  private closing: Promise<void> | undefined;

  constructor(private readonly router: RpcRouter, private readonly tls?: ClientTlsOptions,
    keepAliveIntervalMs?: number, keepAliveTimeoutMs?: number, maxConcurrentStreams?: number,
    access?: GatewayAccessOptions, private readonly readiness = new ClientReadiness(), private readonly reusePort = false,
    private readonly keepaliveMinTimeMs = 5000) {
    if ([keepAliveIntervalMs, keepAliveTimeoutMs].some((value) =>
      value !== undefined && (!Number.isSafeInteger(value) || value < 0 || value > 2_147_483_647))) {
      throw new Error("Invalid gRPC keepalive settings");
    }
    if (maxConcurrentStreams !== undefined && (!Number.isSafeInteger(maxConcurrentStreams) ||
      maxConcurrentStreams < 0 || maxConcurrentStreams > 0xffffffff)) throw new Error("Invalid gRPC stream limit");
    if (!Number.isSafeInteger(keepaliveMinTimeMs) || keepaliveMinTimeMs < 0 || keepaliveMinTimeMs > 2_147_483_647) {
      throw new Error("Invalid gRPC keepalive minimum");
    }
    this.unsubscribeHealth = router.onHealthChange((serving) => {
      for (const call of this.healthWatches) {
        if (!call.cancelled && !call.request.service) call.write({ status: serving ? "SERVING" : "NOT_SERVING" });
      }
    });
    this.server = new grpc.Server({
      ...(keepAliveIntervalMs === undefined ? {} : { "grpc.keepalive_time_ms": keepAliveIntervalMs }),
      ...(keepAliveTimeoutMs ? { "grpc.keepalive_timeout_ms": keepAliveTimeoutMs } : {}),
      ...(maxConcurrentStreams ? { "grpc.max_concurrent_streams": maxConcurrentStreams } : {}),
      "grpc.max_receive_message_length": router.raft.maxRequestBytes + 512 * 1024,
      "grpc.max_send_message_length": 2_147_483_647,
    });
    this.injector = this.server.createConnectionInjector(grpc.ServerCredentials.createInsecure());
    this.gateway = new Gateway(router, tls, false, access, this.readiness);
    this.http = http.createServer(this.gateway.handleRequest);
    this.http.requestTimeout = 30_000;
    this.http.on("request", (request, response) => {
      const socket = request.socket;
      this.httpSockets.set(socket, (this.httpSockets.get(socket) ?? 0) + 1);
      let finished = false;
      const complete = () => {
        if (finished) return;
        finished = true;
        const count = Math.max(0, (this.httpSockets.get(socket) ?? 1) - 1);
        if (socket.destroyed) this.httpSockets.delete(socket);
        else {
          this.httpSockets.set(socket, count);
          if (this.shuttingDown && count === 0) socket.end();
        }
      };
      response.once("finish", complete);
      response.once("close", complete);
    });
    const definitions = services();
    for (const service of serviceNames) {
      const handlers: grpc.UntypedServiceImplementation = {};
      const wireDefinitions: Record<string, grpc.MethodDefinition<object, object>> = {};
      for (const [name, definition] of Object.entries(definitions[service])) {
        wireDefinitions[name] = { ...definition, responseSerialize: (value: object) =>
          definition.responseSerialize(jsonResponse(service, name, value as Wire)) };
        if (service === "Watch" && name === "Watch") {
          handlers[name] = (call: grpc.ServerDuplexStream<Wire, Wire>) => {
            const observation = observeCall(call, router, definition);
            call.on("data", () => observation.received());
            const context = contextFor(call, this.tls?.certificateAuth ?? this.tls?.requireClientCertificate ?? false, router, true);
            try {
              router.checkRequest(service, name, {}, context, true);
              new WatchStream(call, router, context);
            } catch (error) { fail(call, error); }
          };
        } else if (service === "Lease" && name === "LeaseKeepAlive") {
          handlers[name] = (call: grpc.ServerDuplexStream<Wire, Wire>) => {
            const observation = observeCall(call, router, definition);
            const context = contextFor(call, this.tls?.certificateAuth ?? this.tls?.requireClientCertificate ?? false, router, true);
            void (async () => {
              router.checkRequest(service, name, {}, context, true);
              for await (const request of call.iterator({ destroyOnReturn: false })) {
                observation.received();
                const response = await router.keepAlive(int64(request.ID).toString(), context);
                await write(call, response, context.signal);
              }
              if (!call.cancelled) call.end();
            })().catch((error: unknown) => fail(call, error));
          };
        } else if (definition.responseStream) {
          handlers[name] = (call: grpc.ServerWritableStream<Wire, Wire>) => {
            observeCall(call, router, definition);
            const context = contextFor(call, this.tls?.certificateAuth ?? this.tls?.requireClientCertificate ?? false, router, true);
            void this.stream(service, name, call, context).catch((error: unknown) => fail(call, error));
          };
        } else {
          handlers[name] = (call: grpc.ServerUnaryCall<Wire, Wire>, callback: grpc.sendUnaryData<Wire>) => {
            const observation = observeCall(call, router, definition);
            const started = performance.now();
            const context = contextFor(call, this.tls?.certificateAuth ?? this.tls?.requireClientCertificate ?? false, router);
            void router.unary(service, name, call.request, context).then(
              (value) => {
                router.observeUnary(service, name, started);
                if (!call.cancelled) observation.sent();
                observation.finish(0);
                callback(null, value);
              }, (error: unknown) => {
                router.observeUnary(service, name, started);
                const status = streamError(error);
                observation.finish(status.code);
                callback(status);
              },
            );
          };
        }
      }
      this.addService(wireDefinitions, handlers);
    }
    const health = healthService();
    this.addService(health, {
      Check: (call: grpc.ServerUnaryCall<Wire, Wire>, callback: grpc.sendUnaryData<Wire>) => {
        const observation = observeCall(call, router, health.Check!);
        try { router.checkRequest("Health", "Check", call.request, contextFor(call, false, router)); }
        catch (error) { const status = streamError(error); observation.finish(status.code); callback(status); return; }
        if (call.request.service) {
          observation.finish(5);
          callback(streamError(new EtcdError(RpcCode.NotFound, "unknown service")));
        } else {
          observation.sent(); observation.finish(0);
          callback(null, { status: router.serving ? "SERVING" : "NOT_SERVING" });
        }
      },
      List: (call: grpc.ServerUnaryCall<Wire, Wire>, callback: grpc.sendUnaryData<Wire>) => {
        const observation = observeCall(call, router, health.List!);
        try { router.checkRequest("Health", "List", call.request, contextFor(call, false, router)); }
        catch (error) { const status = streamError(error); observation.finish(status.code); callback(status); return; }
        observation.sent(); observation.finish(0);
        callback(null, { statuses: { "": { status: router.serving ? "SERVING" : "NOT_SERVING" } } });
      },
      Watch: (call: grpc.ServerWritableStream<Wire, Wire>) => {
        observeCall(call, router, health.Watch!);
        const context = contextFor(call, false, router, true);
        try { router.checkRequest("Health", "Watch", call.request, context, true); }
        catch (error) { fail(call, error); return; }
        call.write({ status: call.request.service ? "SERVICE_UNKNOWN" : router.serving ? "SERVING" : "NOT_SERVING" });
        this.healthWatches.add(call);
        call.once("cancelled", () => this.healthWatches.delete(call));
        call.once("close", () => this.healthWatches.delete(call));
      },
    });
  }

  private addService(definitions: grpc.ServiceDefinition, handlers: grpc.UntypedServiceImplementation): void {
    const gated: grpc.UntypedServiceImplementation = {};
    for (const [name, handler] of Object.entries(handlers)) {
      gated[name] = (call: Surface, callback?: grpc.sendUnaryData<Wire>) => {
        const metadata: Record<string, string> = {};
        if (this.router.tracing?.enabled) {
          for (const key of ["traceparent", "tracestate", "baggage"]) {
            const value = call.metadata.get(key)[0];
            if (typeof value === "string") metadata[key] = value;
          }
        }
        const scope = this.router.tracing?.server(definitions[name]?.path ?? "", metadata);
        const respond: grpc.sendUnaryData<Wire> | undefined = callback && scope
          ? (error, value, trailer, flags) => { scope.end(error); callback(error, value, trailer, flags); } : callback;
        if (scope) {
          const events: EventEmitter = call;
          events.once("cancelled", () => scope.end({ code: 1 }));
          if (!callback) {
            events.once("error", (error: unknown) => scope.end(error));
            events.once("finish", () => scope.end());
            events.once("close", () => scope.end());
          }
        }
        const reject = (error: unknown) => {
          if (respond) respond(streamError(error));
          else fail(call as grpc.ServerWritableStream<Wire, Wire> | grpc.ServerDuplexStream<Wire, Wire>, error);
        };
        const invoke = () => {
          try {
            const action = () => Reflect.apply(handler, undefined, respond ? [call, respond] : [call]);
            if (scope) scope.run(action); else action();
          }
          catch (error) { reject(error); }
        };
        const stopped = () => reject(new EtcdError(RpcCode.Unavailable, "etcdserver: server stopped"));
        if (this.readiness.ready) { invoke(); return; }
        if (this.readiness.closed) { stopped(); return; }
        const events: EventEmitter = call;
        const cancel = this.readiness.whenReady((ready) => {
          events.off("cancelled", cancel);
          events.off("close", cancel);
          if (call.cancelled) return;
          if (ready) invoke(); else stopped();
        });
        events.once("cancelled", cancel);
        events.once("close", cancel);
      };
    }
    this.server.addService(definitions, gated);
  }

  private async stream(service: typeof serviceNames[number], name: string,
    call: grpc.ServerWritableStream<Wire, Wire>, context: RpcContext): Promise<void> {
    this.router.checkRequest(service, name, call.request, context, true);
    if (service === "KV" && name === "RangeStream") {
      const request: Wire & { key: Buffer } = { ...call.request, key: call.request.key ?? Buffer.alloc(0) };
      validateRange(request);
      const order = request.sort_order ?? "NONE", target = request.sort_target ?? "KEY";
      if (!(order === "NONE" || order === 0 || (order === "ASCEND" || order === 1) && (target === "KEY" || target === 0))) {
        throw new EtcdError(RpcCode.Unimplemented, "RangeStream does not support custom sort orders");
      }
      if ([request.min_mod_revision, request.max_mod_revision, request.min_create_revision, request.max_create_revision]
        .some((revision) => int64(revision) !== 0n)) {
        throw new EtcdError(RpcCode.Unimplemented, "RangeStream does not support revision filters");
      }
      if (request.count_only) {
        const result = await this.router.unary("KV", "Range", request, context);
        await write(call, { range_response: { header: result.header, count: result.count } }, context.signal);
      } else {
        const totalLimit = int64(request.limit) || (1n << 63n) - 1n;
        let limit = totalLimit < 10n ? totalLimit : 10n, count = 0n;
        let key = request.key, revision = int64(request.revision), header: Wire | undefined;
        while (!context.signal?.aborted) {
          const result = await this.router.unary("KV", "Range", { ...request, key, limit: limit.toString(),
            revision: revision.toString(), ...(header ? { serializable: true } : {}) }, context);
          if (!header) {
            header = result.header;
            if (revision === 0n) revision = int64(header?.revision);
          }
          const kvs: Wire[] = result.kvs ?? [];
          count += BigInt(kvs.length);
          const more = Boolean(result.more);
          const next = more && kvs.length ? Buffer.concat([kvs.at(-1)!.key, Buffer.from([0])]) : undefined;
          if (!more || count === totalLimit) {
            if (next) {
              const remaining = await this.router.unary("KV", "Range", { key: next, range_end: request.range_end,
                revision: revision.toString(), count_only: true, serializable: true }, context);
              count += int64(remaining.count);
            }
            await write(call, { range_response: { header, kvs, more, count: count.toString() } }, context.signal);
            break;
          }
          if (!next) throw new EtcdError(RpcCode.Internal, "etcdserver: invalid range stream");
          const size = method("KV", "Range").responseSerialize({ header: { revision: header?.revision },
            kvs, more, count: (limit + 1n).toString() }).length;
          await write(call, { range_response: { kvs } }, context.signal);
          const targetSize = this.router.raft.maxRequestBytes;
          if (size < targetSize / 2) limit *= 2n;
          else if (size > targetSize * 2) limit = limit / 2n || 1n;
          if (limit > totalLimit - count) limit = totalLimit - count;
          key = next;
        }
      }
    } else if (service === "Maintenance" && name === "Snapshot") {
      const snapshot = await this.router.snapshot(context);
      const header = this.router.header();
      for (const chunk of snapshotChunks(snapshot, header)) await write(call, chunk, context.signal);
    } else if (service === "Election" && name === "Observe") {
      const identity = await this.router.authorize(context);
      for await (const result of this.router.coordination.observe(Buffer.from(call.request.name ?? []), identity, context.signal)) {
        await write(call, { header: this.router.header(result.revision), kv: result.kv }, context.signal);
      }
    } else {
      throw new Error("Unknown streaming method");
    }
    if (!call.cancelled) call.end();
  }

  async bind(addresses: readonly string[], grpcOnly = false): Promise<void> {
    if (!grpcOnly) attachHttp2Gateway(this.server, this.gateway);
    enforceKeepalive(this.server, this.keepaliveMinTimeMs || 5000, grpcOnly);
    const bindings = new Map<string, { url: URL; socket: ReturnType<typeof unixAddress>; plain: boolean; secure: boolean }>();
    for (const address of addresses) {
      const socketAddress = unixAddress(address), url = new URL(address);
      const secure = socketAddress?.secure ?? url.protocol === "https:";
      if (!socketAddress && (!["http:", "https:"].includes(url.protocol) || !url.hostname || url.username || url.password ||
        url.pathname !== "/" || url.search || url.hash)) throw new Error("Invalid client URL: " + address);
      if (secure && !this.tls) throw new Error("Client TLS credentials are required");
      const key = socketAddress ? "unix:" + socketAddress.path : "tcp:" + url.hostname + ":" + (url.port || (secure ? 443 : 80));
      const binding = bindings.get(key) ?? { url, socket: socketAddress, plain: false, secure: false };
      if (secure) binding.secure = true; else binding.plain = true;
      bindings.set(key, binding);
    }
    for (const binding of bindings.values()) {
      const { url, socket: socketAddress } = binding;
      const route = (socket: net.Socket, grpcTraffic: boolean) => {
        if (this.shuttingDown) { socket.destroy(); return; }
        if (grpcTraffic) this.injector.injectConnection(socket);
        else {
          this.httpSockets.set(socket, 0);
          socket.once("close", () => this.httpSockets.delete(socket));
          this.http.emit("connection", socket);
        }
      };
      const secureListener = binding.secure
        ? tls.createServer({ key: this.tls!.key, cert: this.tls!.cert, ...this.tls,
          ...(this.tls?.ca ? { ca: this.tls.ca } : {}), requestCert: this.tls?.requireClientCertificate ?? false,
          rejectUnauthorized: true, ALPNProtocols: grpcOnly ? ["h2"] : ["h2", "http/1.1"] }, (socket) => {
            if (grpcOnly && socket.alpnProtocol !== "h2") { socket.destroy(); return; }
            if (acceptCertificate(socket, this.tls?.crlFile, this.tls)) route(socket, socket.alpnProtocol === "h2");
          }) : undefined;
      const listener = !binding.plain ? secureListener! : net.createServer((socket) => {
          let prefix = Buffer.alloc(0);
          const inspect = (chunk: Buffer) => {
            prefix = Buffer.concat([prefix, chunk]);
            if (secureListener && prefix[0] === 0x16) {
              socket.pause();
              socket.off("data", inspect);
              secureListener.emit("connection", replayConnection(socket, prefix) as unknown as net.Socket);
              return;
            }
            if (prefix.length < 4) return;
            socket.pause();
            socket.off("data", inspect);
            if (prefix.subarray(0, 4).equals(Buffer.from("PRI "))) {
              this.injector.injectConnection(replayConnection(socket, prefix));
            } else if (grpcOnly) {
              socket.destroy();
            } else {
              socket.unshift(prefix);
              route(socket, false);
              socket.resume();
            }
          };
          socket.on("data", inspect);
        });
      listener.on("connection", (socket) => {
        socket.setNoDelay(true);
        this.sockets.add(socket);
        socket.once("close", () => this.sockets.delete(socket));
        socket.on("error", () => {});
      });
      this.listeners.push(listener);
      await new Promise<void>((resolve, reject) => {
        const onError = (error: Error) => reject(error);
        listener.once("error", onError);
        const onListening = () => { listener.off("error", onError); resolve(); };
        if (socketAddress) listener.listen(socketAddress.path, onListening);
        else listenTcp(listener, Number(url.port || (binding.secure ? 443 : 80)), url.hostname.replace(/^\[|\]$/g, ""), this.reusePort, onListening);
      });
    }
  }

  close(): Promise<void> {
    if (this.closing) return this.closing;
    this.unsubscribeHealth();
    for (const call of this.healthWatches) {
      if (!call.cancelled) {
        if (!call.request.service) call.write({ status: "NOT_SERVING" });
        call.end();
      }
    }
    this.healthWatches.clear();
    this.closing = (async () => {
      this.shuttingDown = true;
      const listeners = this.listeners.map((listener) => new Promise<void>((resolve) => listener.close(() => resolve())));
      this.http.closeIdleConnections();
      for (const [socket, requests] of this.httpSockets) if (!requests) socket.end();
      let timer: NodeJS.Timeout | undefined;
      try {
        const grpcClosed = new Promise<void>((resolve) => this.server.tryShutdown(() => resolve()));
        const forced = new Promise<void>((resolve) => {
          timer = setTimeout(() => {
            this.server.forceShutdown();
            for (const socket of this.sockets) socket.destroy();
            // A forced shutdown may leave the graceful callback pending.
            resolve();
          }, 5000);
          timer.unref();
        });
        await Promise.race([Promise.all([...listeners, grpcClosed]), forced]);
      } finally { clearTimeout(timer); this.injector.destroy(); }
    })();
    return this.closing;
  }
}
