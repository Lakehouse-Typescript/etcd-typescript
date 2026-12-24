import { createHmac, randomBytes, timingSafeEqual } from "node:crypto";
import * as http from "node:http";
import { listenTcp, trackConnections } from "../core/listener.js";
import * as https from "node:https";
import type { TLSSocket, TlsOptions } from "node:tls";
import type { ClientTls } from "../client/endpoint.js";
import { decode, encode } from "../core/state.js";
import { EtcdError, EtcdServerError, RpcCode } from "../core/errors.js";
import { checkPeerIdentity, type CertificateRestrictions } from "../core/revocation.js";
import type { TlsPolicy } from "../core/tls-policy.js";
import { unixAddress } from "../protocol/address.js";
import { acceptPeerCertificate } from "./peer-tls.js";
import { NotLeaderError, type Raft } from "./node.js";
import type {
  AppendRequest, AppendResponse, HeartbeatRequest, Member, Operation, PeerHash, PeerTransport, ProposalResult, ReceivedSnapshot,
  SnapshotRequest, SnapshotResponse, VoteRequest, VoteResponse,
} from "./types.js";

/** The certificate for connections between members. Buffers hold the contents of PEM files. */
export interface PeerTls extends CertificateRestrictions, TlsPolicy {
  /** The authorities of the certificates of other members. */
  ca?: Buffer;
  /** The certificate, with its chain. It needs to allow use as a server and as a client. */
  cert: Buffer;
  /** The private key. */
  key: Buffer;
  /** Accepts any certificate. `peerAutoTls` sets it. */
  auto?: boolean;
  /** Requires certificates that an authority of the system signed, when `ca` is missing. */
  clientCertAuth?: boolean;
  /** The path of a file with revoked certificates. */
  crlFile?: string;
  /** Does not compare the address of a member with its certificate. */
  skipClientSanVerification?: boolean;
  /** The host name to expect in the certificates of other members, in place of their address. */
  serverName?: string;
}

export function peerRequestTls(server?: PeerTls, client?: ClientTls): https.RequestOptions {
  return {
    ...(server ? { ...(server.ca ? { ca: server.ca } : {}), cert: server.cert, key: server.key,
      ...(server.minVersion ? { minVersion: server.minVersion } : {}),
      ...(server.maxVersion ? { maxVersion: server.maxVersion } : {}),
      ...(server.ciphers ? { ciphers: server.ciphers } : {}),
      ...(server.serverName ? { servername: server.serverName } : {}),
      ...(server.auto ? { rejectUnauthorized: false } : {}),
      checkServerIdentity: checkPeerIdentity(server.crlFile, server) } : {}),
    ...(client?.rootCertificates ? { ca: client.rootCertificates } : {}),
    ...(client?.certificateChain ? { cert: client.certificateChain } : {}),
    ...(client?.privateKey ? { key: client.privateKey } : {}),
  };
}
interface Envelope<T> { clusterId: string; from: string; payload: T }
type Reply<T> = { ok: true; value: T } | { ok: false; code: number; message: string; leaderId?: string | null };

function hostname(url: URL): string { return url.hostname.replace(/^\[|\]$/g, ""); }

/** Members send many messages to the same few addresses. */
const parsedUrls = new Map<string, URL>();

/** Reads the address of a member. Do not change the result, because later calls return it again. */
export function peerUrl(value: string): URL {
  const known = parsedUrls.get(value);
  if (known) return known;
  const socket = unixAddress(value);
  const url = URL.canParse(value) ? new URL(value) : undefined;
  if (!url || url.username || url.password || url.search || url.hash ||
    !socket && (!["http:", "https:"].includes(url.protocol) || !hostname(url) || url.pathname !== "/")) {
    throw new EtcdServerError("INVALID_OPTIONS", "Invalid peer URL: " + value);
  }
  if (parsedUrls.size >= 1000) parsedUrls.clear();
  parsedUrls.set(value, url);
  return url;
}

export function peerOrigin(url: URL): string {
  return unixAddress(url.href) ? url.href : url.origin;
}

export function peerSecure(url: URL): boolean {
  return url.protocol === "https:" || url.protocol === "unixs:";
}

export function peerRequest(url: URL, options: https.RequestOptions,
  callback?: (response: http.IncomingMessage) => void): http.ClientRequest {
  const socket = unixAddress(url.href);
  const request = peerSecure(url) ? https.request : http.request;
  if (!socket) return request(url, options, callback);
  const { localAddress: _localAddress, ...socketOptions } = options;
  return request({ ...socketOptions, protocol: socket.secure ? "https:" : "http:",
    hostname: url.hostname || "localhost", socketPath: socket.path }, callback);
}

export function peerGet(url: URL, options: https.RequestOptions,
  callback: (response: http.IncomingMessage) => void): http.ClientRequest {
  const request = peerRequest(url, { ...options, method: "GET" }, callback);
  request.end();
  return request;
}

export function listenPeer(server: http.Server | https.Server, url: URL, callback: () => void, reusePort = false): void {
  const socket = unixAddress(url.href);
  if (socket) server.listen(socket.path, callback);
  else listenTcp(server, Number(url.port || (peerSecure(url) ? 443 : 80)), hostname(url), reusePort, callback);
}

function signature(secret: Buffer, context: string, body: Buffer): string {
  return createHmac("sha256", secret).update(context).update(body).digest("hex");
}

function equalSignature(expected: string, actual: string | undefined): boolean {
  if (!actual || !/^[0-9a-f]{64}$/.test(actual)) return false;
  return timingSafeEqual(Buffer.from(expected, "hex"), Buffer.from(actual, "hex"));
}

const MAX_BODY = 512 * 1024 * 1024;

async function readBody(stream: NodeJS.ReadableStream): Promise<Buffer> {
  const chunks: Buffer[] = [];
  let length = 0;
  for await (const raw of stream as AsyncIterable<Buffer>) {
    const chunk = Buffer.from(raw);
    length += chunk.length;
    if (length > MAX_BODY) throw new EtcdError(RpcCode.ResourceExhausted, "Peer message is too large");
    chunks.push(chunk);
  }
  return Buffer.concat(chunks, length);
}

export class HttpPeerTransport implements PeerTransport {
  constructor(private readonly clusterId: string, private readonly id: string, private readonly secret: Buffer,
    private readonly tls?: PeerTls, private readonly timeoutMs = 5000, private readonly clientTls?: ClientTls,
    private readonly localAddress?: string) {
    if (secret.length < 32) throw new Error("Peer secret must contain at least 32 bytes");
  }

  private async request<T>(member: Member, path: string, payload: unknown, signal?: AbortSignal): Promise<T> {
    const body = encode({ clusterId: this.clusterId, from: this.id, payload } satisfies Envelope<unknown>);
    const timestamp = Date.now().toString(), nonce = randomBytes(16).toString("hex");
    const headers = {
      "content-type": "application/octet-stream", "content-length": body.length,
      "x-etcd-time": timestamp, "x-etcd-nonce": nonce,
      "x-etcd-signature": signature(this.secret, `POST\n${path}\n${timestamp}\n${nonce}\n`, body),
    };
    let response: http.IncomingMessage | undefined;
    for (const address of member.peerUrls) {
      const url = peerUrl(address);
      if (peerSecure(url) && !this.tls) continue;
      try {
        response = await new Promise<http.IncomingMessage>((resolve, reject) => {
          const options: https.RequestOptions = { ...peerRequestTls(this.tls, this.clientTls),
            ...(this.localAddress ? { localAddress: this.localAddress } : {}), ...(signal ? { signal } : {}), method: "POST", path, headers };
          const request = peerRequest(url, options, resolve);
          request.setTimeout(this.timeoutMs, () => request.destroy(new Error("Peer request timed out")));
          request.on("error", reject);
          request.end(body);
        });
        break;
      } catch { if (signal?.aborted) throw new Error("Peer request cancelled"); }
    }
    if (!response) throw new EtcdError(RpcCode.Unavailable, "etcdserver: peer unavailable");
    const data = await readBody(response);
    const received = response.headers["x-etcd-signature"];
    if (response.statusCode !== 200 || typeof received !== "string" ||
      !equalSignature(signature(this.secret, `response\n${nonce}\n`, data), received)) {
      throw new EtcdError(RpcCode.Unavailable, "etcdserver: invalid peer response");
    }
    const reply = decode<Reply<T>>(data);
    if (reply.ok) return reply.value;
    if (reply.leaderId !== undefined) throw new NotLeaderError(reply.leaderId);
    throw new EtcdError(reply.code, reply.message);
  }

  probe(member: Member, signal: AbortSignal): Promise<void> { return this.request(member, "/raft/probe", null, signal); }

  vote(member: Member, request: VoteRequest): Promise<VoteResponse> { return this.request(member, request.preVote ? "/raft/prevote" : "/raft/vote", request); }
  peerHash(member: Member, revision: bigint): Promise<PeerHash> { return this.request(member, "/raft/hash", revision.toString()); }
  async memberVersion(): Promise<string> { return "3.7.0"; }
  heartbeat(member: Member, request: HeartbeatRequest): Promise<number> { return this.request(member, "/raft/heartbeat", request); }
  append(member: Member, request: AppendRequest): Promise<AppendResponse> { return this.request(member, "/raft/append", request); }
  snapshot(member: Member, request: SnapshotRequest): Promise<SnapshotResponse> {
    const { term, leaderId, snapshot = request.full!() } = request;
    return this.request(member, "/raft/snapshot", { term, leaderId, snapshot } satisfies ReceivedSnapshot);
  }
  timeoutNow(member: Member, term: number, leaderId: string): Promise<void> {
    return this.request(member, "/raft/timeout", { term, leaderId });
  }
  forward(member: Member, operation: Operation): Promise<ProposalResult> { return this.request(member, "/raft/forward", operation); }
}

export class PeerListener {
  private readonly server: http.Server | https.Server;
  private readonly destroyConnections: () => void;
  private readonly nonces = new Map<string, number>();

  constructor(private readonly raft: Raft, private readonly secret: Buffer, private readonly url: URL, tls?: PeerTls,
    private readonly reusePort = false) {
    if (secret.length < 32) throw new Error("Peer secret must contain at least 32 bytes");
    if (peerSecure(url) && !tls) throw new Error("Peer TLS credentials are required");
    const handle = (request: http.IncomingMessage, response: http.ServerResponse) => {
      void this.handle(request, response).catch(() => {
        if (!response.headersSent) response.writeHead(403);
        response.end();
      });
    };
    const tlsOptions: TlsOptions = { ...tls, requestCert: !tls?.auto && Boolean(tls?.ca || tls?.clientCertAuth), rejectUnauthorized: true };
    this.server = peerSecure(url) ? https.createServer(tlsOptions, handle) : http.createServer(handle);
    this.destroyConnections = trackConnections(this.server);
    if (peerSecure(url) && tls) {
      (this.server as https.Server).prependListener("secureConnection", (socket: TLSSocket) => acceptPeerCertificate(socket, tls));
    }
    this.server.requestTimeout = 30_000;
  }

  private async handle(request: http.IncomingMessage, response: http.ServerResponse): Promise<void> {
    const path = request.url ?? "";
    const timestamp = request.headers["x-etcd-time"], nonce = request.headers["x-etcd-nonce"], sig = request.headers["x-etcd-signature"];
    if (request.method !== "POST" || !/^\/raft\/(vote|prevote|heartbeat|append|snapshot|timeout|forward|hash|probe)$/.test(path) ||
      typeof timestamp !== "string" || typeof nonce !== "string" || typeof sig !== "string" ||
      !/^\d+$/.test(timestamp) || !/^[0-9a-f]{32}$/.test(nonce) || Math.abs(Date.now() - Number(timestamp)) > 30_000) {
      throw new Error("Invalid peer request");
    }
    const body = await readBody(request);
    if (!equalSignature(signature(this.secret, `POST\n${path}\n${timestamp}\n${nonce}\n`, body), sig)) throw new Error("Invalid peer signature");
    const now = Date.now();
    for (const [key, expires] of this.nonces) if (expires < now) this.nonces.delete(key);
    if (this.nonces.has(nonce) || this.nonces.size >= 100_000) throw new Error("Repeated peer request");
    this.nonces.set(nonce, now + 60_000);
    const envelope = decode<Envelope<unknown>>(body);
    if (envelope.clusterId !== this.raft.clusterId || !envelope.from) throw new Error("Invalid peer cluster");
    let reply: Reply<unknown>;
    try {
      let value: unknown;
      switch (path) {
        case "/raft/probe": value = null; break;
        case "/raft/hash": {
          const revision = BigInt(envelope.payload as string), mvcc = this.raft.state.mvcc;
          value = { revision: mvcc.revision.toString(), ...await mvcc.hash(revision) } satisfies PeerHash;
          break;
        }
        case "/raft/heartbeat": {
          const payload = envelope.payload as HeartbeatRequest;
          if (payload.leaderId !== envelope.from) throw new Error("Invalid leader");
          value = await this.raft.receiveHeartbeat(payload.term, payload.leaderId, payload.commitIndex);
          break;
        }
        case "/raft/vote": case "/raft/prevote": {
          const payload = envelope.payload as VoteRequest;
          if (payload.candidateId !== envelope.from) throw new Error("Invalid candidate");
          value = path === "/raft/prevote" ? this.raft.receivePreVote(payload) : await this.raft.receiveVote(payload);
          break;
        }
        case "/raft/append": {
          const payload = envelope.payload as AppendRequest;
          if (payload.leaderId !== envelope.from) throw new Error("Invalid leader");
          value = await this.raft.receiveAppend(payload);
          break;
        }
        case "/raft/snapshot": {
          const payload = envelope.payload as ReceivedSnapshot;
          if (payload.leaderId !== envelope.from) throw new Error("Invalid leader");
          value = await this.raft.receiveSnapshot(payload);
          break;
        }
        case "/raft/timeout": {
          const payload = envelope.payload as { term: number; leaderId: string };
          if (payload.leaderId !== envelope.from) throw new Error("Invalid leader");
          this.raft.receiveTimeoutNow(payload.term, payload.leaderId);
          value = null;
          break;
        }
        default: {
          const operation = envelope.payload as Operation;
          if (operation.kind === "announce" && operation.member.id !== envelope.from) throw new Error("Invalid announcement");
          value = await this.raft.accept(operation);
        }
      }
      reply = { ok: true, value };
    } catch (error) {
      reply = error instanceof NotLeaderError ? { ok: false, code: error.status, message: error.message, leaderId: error.leaderId } :
        error instanceof EtcdError ? { ok: false, code: error.status, message: error.message } :
          { ok: false, code: RpcCode.Internal, message: "etcdserver: internal error" };
    }
    const data = encode(reply);
    response.writeHead(200, { "content-type": "application/octet-stream", "content-length": data.length,
      "x-etcd-signature": signature(this.secret, `response\n${nonce}\n`, data) });
    response.end(data);
  }

  listen(): Promise<void> {
    return new Promise((resolve, reject) => {
      this.server.once("error", reject);
      listenPeer(this.server, this.url, () => {
        this.server.off("error", reject);
        resolve();
      }, this.reusePort);
    });
  }

  close(): Promise<void> {
    return new Promise((resolve) => {
      this.server.close(() => resolve());
      this.destroyConnections();
      this.server.closeAllConnections();
    });
  }
}
