import { EventEmitter, once } from "node:events";
import * as http from "node:http";
import * as http2 from "node:http2";
import { listenTcp, trackConnections } from "../core/listener.js";
import { TLSSocket } from "node:tls";
import { StringDecoder } from "node:string_decoder";
import type * as grpc from "@grpc/grpc-js";
import { EtcdError, EtcdServerError, RpcCode } from "../core/errors.js";
import { listenUrl } from "./config.js";
import { acceptCertificate } from "../core/revocation.js";
import { unixAddress, type UnixAddress } from "../protocol/address.js";
import { jsonRequest, jsonResponse, method, type ServiceName } from "../protocol/schema.js";
import { parseJson } from "../protocol/json.js";
import type { ClientTlsOptions } from "./grpc.js";
import { ETCD_VERSION, type RpcContext, type RpcRouter, type Wire } from "./rpc.js";
import { streamError, WatchStream } from "./watch.js";
import { handleProfiler } from "./profiling.js";
import type { ClientReadiness } from "./readiness.js";
import { debugVariables } from "./debug.js";

type Route = readonly [ServiceName, string];
type GatewayRequest = http.IncomingMessage | http2.Http2ServerRequest;
interface GatewayResponse extends EventEmitter {
  readonly destroyed: boolean;
  readonly writableEnded: boolean;
  readonly headersSent: boolean;
  setHeader(name: string, value: string): unknown;
  writeHead(status: number, headers?: Record<string, string>): unknown;
  write(chunk: string): boolean;
  end(): unknown;
  end(chunk: string | Buffer): unknown;
}
/** Who may use the JSON gateway. */
export interface GatewayAccessOptions {
  /** The origins that browsers may call from. Default: every origin. */
  cors?: readonly string[] | undefined;
  /** The host names that requests may use. Default: every host. */
  hostWhitelist?: readonly string[] | undefined;
  /** Serves CPU and heap profiles below `/debug/pprof`. Default: `false`. */
  enablePprof?: boolean | undefined;
}

const routes: Record<string, Route> = {
  "/v3/kv/range": ["KV", "Range"], "/v3/kv/put": ["KV", "Put"],
  "/v3/kv/deleterange": ["KV", "DeleteRange"], "/v3/kv/txn": ["KV", "Txn"],
  "/v3/kv/compaction": ["KV", "Compact"], "/v3/lease/grant": ["Lease", "LeaseGrant"],
  "/v3/lease/revoke": ["Lease", "LeaseRevoke"], "/v3/lease/keepalive": ["Lease", "LeaseKeepAlive"],
  "/v3/lease/timetolive": ["Lease", "LeaseTimeToLive"], "/v3/lease/leases": ["Lease", "LeaseLeases"],
  "/v3/kv/lease/revoke": ["Lease", "LeaseRevoke"], "/v3/kv/lease/timetolive": ["Lease", "LeaseTimeToLive"],
  "/v3/kv/lease/leases": ["Lease", "LeaseLeases"],
  "/v3/cluster/member/add": ["Cluster", "MemberAdd"], "/v3/cluster/member/remove": ["Cluster", "MemberRemove"],
  "/v3/cluster/member/update": ["Cluster", "MemberUpdate"], "/v3/cluster/member/list": ["Cluster", "MemberList"],
  "/v3/cluster/member/promote": ["Cluster", "MemberPromote"],
  "/v3/maintenance/alarm": ["Maintenance", "Alarm"], "/v3/maintenance/status": ["Maintenance", "Status"],
  "/v3/maintenance/defragment": ["Maintenance", "Defragment"], "/v3/maintenance/hash": ["Maintenance", "Hash"],
  "/v3/maintenance/hashkv": ["Maintenance", "HashKV"], "/v3/maintenance/snapshot": ["Maintenance", "Snapshot"],
  "/v3/maintenance/transfer-leadership": ["Maintenance", "MoveLeader"], "/v3/maintenance/downgrade": ["Maintenance", "Downgrade"],
  "/v3/auth/enable": ["Auth", "AuthEnable"], "/v3/auth/disable": ["Auth", "AuthDisable"],
  "/v3/auth/status": ["Auth", "AuthStatus"], "/v3/auth/authenticate": ["Auth", "Authenticate"],
  "/v3/auth/user/add": ["Auth", "UserAdd"], "/v3/auth/user/get": ["Auth", "UserGet"],
  "/v3/auth/user/list": ["Auth", "UserList"], "/v3/auth/user/delete": ["Auth", "UserDelete"],
  "/v3/auth/user/changepw": ["Auth", "UserChangePassword"], "/v3/auth/user/grant": ["Auth", "UserGrantRole"],
  "/v3/auth/user/revoke": ["Auth", "UserRevokeRole"], "/v3/auth/role/add": ["Auth", "RoleAdd"],
  "/v3/auth/role/get": ["Auth", "RoleGet"], "/v3/auth/role/list": ["Auth", "RoleList"],
  "/v3/auth/role/delete": ["Auth", "RoleDelete"], "/v3/auth/role/grant": ["Auth", "RoleGrantPermission"],
  "/v3/auth/role/revoke": ["Auth", "RoleRevokePermission"],
  "/v3/lock/lock": ["Lock", "Lock"], "/v3/lock/unlock": ["Lock", "Unlock"],
  "/v3/election/campaign": ["Election", "Campaign"], "/v3/election/proclaim": ["Election", "Proclaim"],
  "/v3/election/leader": ["Election", "Leader"], "/v3/election/observe": ["Election", "Observe"],
  "/v3/election/resign": ["Election", "Resign"], "/v3/watch": ["Watch", "Watch"],
};

function json(value: unknown): string {
  return JSON.stringify(value, function (key, current: unknown) {
    const original: unknown = this[key];
    return original instanceof Uint8Array ? Buffer.from(original).toString("base64") : current;
  });
}

async function body(request: GatewayRequest): Promise<Wire> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const raw of request) {
    const chunk = Buffer.from(raw as Uint8Array);
    size += chunk.length;
    if (size > 16 * 1024 * 1024) throw new EtcdError(RpcCode.ResourceExhausted, "Request is too large");
    chunks.push(chunk);
  }
  try {
    const value = parseJson(Buffer.concat(chunks).toString("utf8") || "{}");
    if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error();
    return value as Wire;
  } catch { throw new EtcdError(RpcCode.InvalidArgument, "Invalid JSON request"); }
}

async function* messages(request: GatewayRequest): AsyncGenerator<Wire> {
  const decoder = new StringDecoder("utf8"), limit = 16 * 1024 * 1024;
  let pending = "", cursor = 0, depth = 0, quoted = false, escaped = false;
  const consume = function* (part: string): Generator<Wire> {
    pending += part;
    while (cursor < pending.length) {
      const character = pending[cursor++]!;
      if (quoted) {
        if (escaped) escaped = false;
        else if (character === "\\") escaped = true;
        else if (character === '"') quoted = false;
      } else if (character === '"') quoted = true;
      else if (character === "{" || character === "[") depth++;
      else if (character === "}" || character === "]") {
        if (--depth < 0) throw new EtcdError(RpcCode.InvalidArgument, "Invalid JSON request");
        if (depth === 0) {
          const raw = pending.slice(0, cursor);
          if (Buffer.byteLength(raw) > limit) throw new EtcdError(RpcCode.ResourceExhausted, "Request is too large");
          try {
            const value = parseJson(raw);
            if (!value || typeof value !== "object" || Array.isArray(value)) throw new Error();
            yield value as Wire;
          } catch { throw new EtcdError(RpcCode.InvalidArgument, "Invalid JSON request"); }
          pending = pending.slice(cursor); cursor = 0;
        }
      } else if (depth === 0 && /\s/.test(character)) {
        pending = pending.slice(cursor); cursor = 0;
      } else if (depth === 0) throw new EtcdError(RpcCode.InvalidArgument, "Invalid JSON request");
    }
    if (pending.length > limit) throw new EtcdError(RpcCode.ResourceExhausted, "Request is too large");
  };
  for await (const chunk of request) yield* consume(decoder.write(Buffer.from(chunk as Uint8Array)));
  yield* consume(decoder.end());
  if (depth || quoted) throw new EtcdError(RpcCode.InvalidArgument, "Invalid JSON request");
}

function decodeMessage(service: ServiceName, operation: string, value: Wire): Wire {
  try {
    const definition = method(service, operation);
    return definition.requestDeserialize(definition.requestSerialize(jsonRequest(service, operation, value))) as Wire;
  } catch { throw new EtcdError(RpcCode.InvalidArgument, "Invalid request"); }
}

function httpStatus(code: number): number {
  switch (code) {
    case RpcCode.Cancelled: return 499;
    case RpcCode.InvalidArgument: case RpcCode.OutOfRange: return 400;
    case RpcCode.Unauthenticated: return 401;
    case RpcCode.PermissionDenied: return 403;
    case RpcCode.NotFound: return 404;
    case RpcCode.AlreadyExists: case RpcCode.Aborted: return 409;
    case RpcCode.FailedPrecondition: return 400;
    case RpcCode.ResourceExhausted: return 429;
    case RpcCode.Unimplemented: return 501;
    case RpcCode.Unavailable: return 503;
    case RpcCode.DeadlineExceeded: return 504;
    default: return 500;
  }
}

function sendError(response: GatewayResponse, error: unknown): void {
  if (response.destroyed || response.writableEnded) return;
  const { code, details } = streamError(error);
  if (!response.headersSent) {
    response.writeHead(httpStatus(code), { "content-type": "application/json" });
    response.end(json({ error: details, message: details, code, details: [] }));
  } else {
    response.end(json({ error: { message: details, code } }) + "\n");
  }
}

async function send(response: GatewayResponse, value: unknown, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return;
  if (!response.write(json({ result: value }) + "\n")) await once(response, "drain", { signal });
}

class HttpWatch extends EventEmitter {
  constructor(private readonly response: GatewayResponse) {
    super();
    response.on("drain", () => this.emit("drain"));
    response.on("close", () => { this.emit("cancelled"); this.emit("close"); });
    this.on("error", (error: unknown) => sendError(response, error));
  }
  get cancelled(): boolean { return this.response.destroyed || this.response.writableEnded; }
  write(value: Wire): boolean { return this.cancelled || this.response.write(json({ result: jsonResponse("Watch", "Watch", value) }) + "\n"); }
  end(): void { this.response.end(); }
}

export class Gateway {
  constructor(private readonly router: RpcRouter, private readonly tls?: ClientTlsOptions,
    private readonly operationalOnly = false, private readonly access?: GatewayAccessOptions,
    private readonly readiness?: ClientReadiness) {}

  readonly handleRequest = (request: GatewayRequest, response: GatewayResponse): void => {
    // A client can go away at any moment. Without a listener that would end the process.
    response.on("error", () => {});
    const handle = (ready: boolean) => {
      if (response.destroyed || response.writableEnded) return;
      if (!ready) { sendError(response, new EtcdError(RpcCode.Unavailable, "etcdserver: server stopped")); return; }
      void this.handle(request, response).catch((error: unknown) => sendError(response, error));
    };
    if (!this.readiness || this.readiness.ready) { handle(true); return; }
    if (this.readiness.closed) { handle(false); return; }
    const cancel = this.readiness.whenReady((ready) => { response.off("close", cancel); handle(ready); });
    response.once("close", cancel);
  };

  private async handle(request: GatewayRequest, response: GatewayResponse): Promise<void> {
    const url = new URL(request.url ?? "/", "http://localhost");
    const path = url.pathname.replace(/^\/v3beta\//, "/v3/");
    if (!this.operationalOnly) {
      if (!(request.socket instanceof TLSSocket)) {
        const raw = "authority" in request ? request.authority : request.headers.host ?? "";
        const host = /^\[([^\]]+)\]:[^:]*$/.exec(raw)?.[1] ?? /^([^:]*):[^:]*$/.exec(raw)?.[1] ?? raw;
        const allowed = this.access?.hostWhitelist ?? ["*"];
        if (allowed.length && !allowed.includes("*") && !allowed.includes(host)) {
          response.writeHead(421, { "content-type": "text/plain; charset=utf-8", "x-content-type-options": "nosniff" });
          response.end("etcd received your request, but the Host header was unrecognized.\n");
          return;
        }
      }
      const allowed = this.access?.cors ?? ["*"], origin = request.headers.origin;
      const selected = !allowed.length || allowed.includes("*") ? "*" : origin && allowed.includes(origin) ? origin : undefined;
      if (selected) {
        response.setHeader("access-control-allow-methods", "POST, GET, OPTIONS, PUT, DELETE");
        response.setHeader("access-control-allow-origin", selected);
        response.setHeader("access-control-allow-headers", "accept, content-type, authorization");
      }
      if (request.method === "OPTIONS") { response.writeHead(200); response.end(); return; }
    }
    if (this.operationalOnly && !/^\/(?:metrics|health|livez|readyz)(?:\/.*)?$/.test(path)) {
      response.writeHead(404);
      response.end();
      return;
    }
    if (this.access?.enablePprof && /^\/debug\/pprof(?:\/|$)/.test(path)) {
      await handleProfiler(request, response, url);
      return;
    }
    if (path === "/debug/vars") {
      if (request.method !== "GET") {
        response.writeHead(405, { allow: "GET", "content-type": "text/plain; charset=utf-8" });
        response.end("Method Not Allowed\n");
      } else {
        response.writeHead(200, { "content-type": "application/json; charset=utf-8" });
        response.end(json(debugVariables(this.router.raft)) + "\n");
      }
      return;
    }
    const socket = request.socket;
    if (this.router.gatewayEnabled && this.tls?.certificateAuth && this.router.raft.state.auth.enabled && path.startsWith("/v3/") &&
      socket instanceof TLSSocket && socket.authorized && socket.getPeerCertificate().subject?.CN) {
      response.writeHead(400, { "content-type": "text/plain; charset=utf-8" });
      response.end("CommonName of client sending a request against gateway will be ignored and not used as expected\n");
      return;
    }
    if (["/health", "/version", "/livez", "/readyz"].includes(path) && request.method !== "GET") {
      response.writeHead(405, { allow: "GET", "content-type": "text/plain; charset=utf-8" });
      response.end("Method Not Allowed\n");
      return;
    }
    if (request.method === "GET" && path === "/version") {
      response.writeHead(200, { "content-type": "application/json" });
      const versions = this.router.raft.state.versions;
      response.end(json({ etcdserver: ETCD_VERSION, etcdcluster: versions.cluster || "not_decided", storage: versions.storage }));
      return;
    }
    if (request.method === "GET" && path === "/metrics") {
      const raft = this.router.raft, size = raft.storageSize();
      const metrics: Array<[string, string | number]> = [
        ["etcd_server_is_leader", Number(raft.isLeader)],
        ["etcd_server_is_learner", Number(raft.isLearner)],
        ["etcd_server_has_leader", Number(raft.leaderId !== null)],
        [`etcd_server_id{server_id="${BigInt(raft.id).toString(16)}"}`, 1],
        [`etcd_server_version{server_version="${ETCD_VERSION}"}`, 1],
        ...(raft.state.versions.cluster
          ? [[`etcd_cluster_version{cluster_version="${raft.state.versions.cluster.split(".").slice(0, 2).join(".")}"}`, 1] as [string, number]]
          : []),
        ["etcd_server_quota_backend_bytes", raft.quotaBackendBytes],
        ["etcd_server_proposals_committed_total", raft.commitIndex],
        ["etcd_server_proposals_applied_total", raft.appliedIndex],
        ["etcd_server_raft_term", raft.currentTerm],
        ["etcd_server_raft_committed_index", raft.commitIndex],
        ["etcd_server_raft_applied_index", raft.appliedIndex],
        ["etcd_mvcc_current_revision", raft.state.mvcc.revision.toString()],
        ["etcd_mvcc_compact_revision", raft.state.mvcc.compactRevision.toString()],
        ["etcd_mvcc_db_total_size_in_bytes", size.total],
        ["etcd_mvcc_db_total_size_in_use_in_bytes", size.used],
        ["etcd_typescript_active_leases", raft.state.leases.list().length],
      ];
      response.writeHead(200, { "content-type": "text/plain; version=0.0.4; charset=utf-8" });
      response.end(metrics.map(([name, value]) => "# TYPE " + name.split("{", 1)[0] + " gauge\n" + name + " " + value + "\n").join("") +
        this.router.metrics.render(raft.state, raft));
      return;
    }
    if (request.method === "GET" && path === "/health") {
      const raft = this.router.raft, excluded = new Set(url.searchParams.getAll("exclude"));
      let reason = "";
      try {
        const alarm = raft.state.alarms().find((item) => !excluded.has(item.alarm));
        if (alarm) reason = "ALARM " + alarm.alarm;
        else if (url.searchParams.get("serializable") !== "true") {
          if (!raft.leaderId) reason = "RAFT NO LEADER";
          else await raft.linearizeLocal();
        }
      } catch (error) { reason = "RANGE ERROR:" + (error instanceof Error ? error.message : String(error)); }
      if (reason) this.router.metrics.healthFailures++;
      else this.router.metrics.healthSuccess++;
      response.writeHead(reason ? 503 : 200, { "content-type": "application/json" });
      response.end(json({ health: String(!reason), reason }) + (reason ? "\n" : ""));
      return;
    }
    const checks: Record<string, readonly string[]> = {
      "/livez": ["serializable_read"],
      "/readyz": ["data_corruption", "serializable_read", "linearizable_read", "non_learner"],
    };
    const root = "/" + path.split("/")[1];
    const available = checks[root];
    const check = path === root ? undefined : path.slice(root.length + 1);
    if (available && (path === root || available.includes(check ?? ""))) {
      if (request.method !== "GET") {
        response.writeHead(405, { allow: "GET", "content-type": "text/plain; charset=utf-8" });
        response.end("Method Not Allowed\n");
        return;
      }
      const excluded = new Set(url.searchParams.getAll("exclude"));
      const selected = check ? [check] : available.filter((name) => !excluded.has(name));
      let reason = "", failed = false;
      for (const name of selected) {
        try {
          const raft = this.router.raft;
          if (name === "data_corruption" && raft.state.alarms().some((a) => a.alarm === "CORRUPT")) throw new Error("alarm activated: CORRUPT");
          if (name === "non_learner" && raft.configuration.members.some((m) => m.id === raft.id && m.learner)) throw new Error("not supported for learner");
          if (name === "linearizable_read") await raft.linearizeLocal();
          reason += "[+]" + name + " ok\n";
        } catch (error) {
          failed = true;
          reason += "[-]" + name + " failed: " + (error instanceof Error ? error.message : String(error)) + "\n";
        }
      }
      response.writeHead(failed ? 503 : 200, { "content-type": "text/plain; charset=utf-8", "x-content-type-options": "nosniff" });
      response.end(failed ? reason : (url.searchParams.has("verbose") ? reason : "") + "ok\n");
      return;
    }
    const route = this.router.gatewayEnabled ? routes[path] : undefined;
    if (request.method !== "POST" || !route) {
      response.writeHead(404);
      response.end();
      return;
    }
    const controller = new AbortController();
    response.once("close", () => controller.abort());
    request.once("aborted", () => controller.abort());
    const token = request.headers.authorization;
    const context: RpcContext = { signal: controller.signal, ...(token ? { token } : {}) };
    const [service, operation] = route;
    if (service === "Watch") {
      this.router.checkRequest(service, operation, {}, context, true);
      response.setHeader("content-type", "application/json");
      response.setHeader("cache-control", "no-cache");
      const stream = new HttpWatch(response);
      new WatchStream(stream as unknown as grpc.ServerDuplexStream<Wire, Wire>, this.router, context);
      // An error also ends the watches, which would otherwise go on writing.
      try { for await (const message of messages(request)) stream.emit("data", decodeMessage(service, operation, message)); }
      catch (error) { stream.emit("error", error); }
      return;
    }
    if (service === "Lease" && operation === "LeaseKeepAlive") {
      this.router.checkRequest(service, operation, {}, context, true);
      response.setHeader("content-type", "application/json");
      for await (const message of messages(request)) {
        const parsed = decodeMessage(service, operation, message);
        const result = await this.router.keepAlive(String(parsed.ID ?? "0"), context);
        await send(response, jsonResponse(service, operation, result), controller.signal);
      }
      response.end();
      return;
    }
    const parsed = decodeMessage(service, operation, await body(request));
    if (service === "Maintenance" && operation === "Snapshot" || service === "Election" && operation === "Observe") {
      this.router.checkRequest(service, operation, parsed, context, true);
    }
    if (service === "Maintenance" && operation === "Snapshot") {
      const snapshot = await this.router.snapshot(context);
      response.writeHead(200, { "content-type": "application/json" });
      for await (const chunk of snapshot) {
        if (controller.signal.aborted) return;
        await send(response, jsonResponse(service, operation, chunk), controller.signal);
      }
      response.end();
      return;
    }
    if (service === "Election" && operation === "Observe") {
      const identity = await this.router.authorize(context);
      response.writeHead(200, { "content-type": "application/json", "cache-control": "no-cache" });
      for await (const result of this.router.coordination.observe(Buffer.from(parsed.name ?? []), identity, controller.signal)) {
        await send(response, jsonResponse(service, operation, { header: this.router.header(result.revision), kv: result.kv }), controller.signal);
      }
      response.end();
      return;
    }
    const result = await this.router.unary(service, operation, parsed, context);
    response.writeHead(200, { "content-type": "application/json" });
    response.end(json(jsonResponse(service, operation, result)));
  }

}

export class GatewayServer {
  private readonly server: http.Server | http2.Http2SecureServer;
  private readonly destroyConnections: () => void;
  private readonly url: URL;
  private readonly unix: UnixAddress | undefined;
  private readonly secure: boolean;

  constructor(address: string, router: RpcRouter, tls?: ClientTlsOptions, operationalOnly = false, access?: GatewayAccessOptions,
    readiness?: ClientReadiness, private readonly reusePort = false) {
    this.unix = unixAddress(address);
    this.url = new URL(listenUrl(address, operationalOnly ? "metrics" : "gateway"));
    this.secure = this.unix?.secure ?? this.url.protocol === "https:";
    if (this.secure && !tls) throw new EtcdServerError("INVALID_OPTIONS", "Gateway TLS credentials are required");
    const handle = new Gateway(router, tls, operationalOnly, access, readiness).handleRequest;
    this.server = this.secure
      ? http2.createSecureServer({ ...tls, cert: tls!.cert, key: tls!.key, ...(tls?.ca ? { ca: tls.ca } : {}),
        requestCert: tls?.requireClientCertificate ?? false, rejectUnauthorized: true, allowHTTP1: true }, handle)
      : http.createServer(handle);
    this.destroyConnections = trackConnections(this.server);
    if (this.secure && tls && (tls.crlFile || tls.allowedCommonNames?.length || tls.allowedHostnames?.length)) {
      this.server.prependListener("secureConnection", (socket: TLSSocket) => acceptCertificate(socket, tls.crlFile, tls));
    }
    if ("requestTimeout" in this.server) this.server.requestTimeout = 30_000;
  }

  listen(): Promise<void> {
    return new Promise((resolve, reject) => {
      this.server.once("error", reject);
      const listening = () => { this.server.off("error", reject); resolve(); };
      if (this.unix) this.server.listen(this.unix.path, listening);
      else listenTcp(this.server, Number(this.url.port || (this.secure ? 443 : 80)),
        this.url.hostname.replace(/^\[|\]$/g, ""), this.reusePort, listening);
    });
  }

  close(): Promise<void> {
    return new Promise((resolve) => {
      this.server.close(() => resolve());
      this.destroyConnections();
      if ("closeAllConnections" in this.server) this.server.closeAllConnections();
    });
  }
}
