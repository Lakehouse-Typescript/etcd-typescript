import { randomBytes } from "node:crypto";
import { open, rename, unlink } from "node:fs/promises";
import type { ClientTls } from "../client/endpoint.js";
import { int64 } from "../core/bytes.js";
import * as http from "node:http";
import * as https from "node:https";
import { checkServerIdentity, type TLSSocket, type TlsOptions } from "node:tls";
import { EtcdError, RpcCode } from "../core/errors.js";
import { trackConnections } from "../core/listener.js";
import { acceptPeerCertificate, PeerHttpsAgent, peerIdentityError, peerTlsReporter, verifyPeerClient } from "./peer-tls.js";
import { decodeMessage, encodeMessage } from "../protocol/schema.js";
import { encodeBytes, readFields, wireBytes } from "../protocol/wire.js";
import { exportEtcdSnapshot } from "../storage/export.js";
import { membershipSnapshot } from "../storage/v2-snapshot.js";
import { decodeRaftMessage, encodeRaftMessage, raftMessage, RaftMessageType as M, type RaftWireMessage } from "./codec.js";
import { decodeLogEntry, encodeLogEntry, memberContext } from "./log-codec.js";
import type { Raft } from "./node.js";
import { listenPeer, peerGet, peerOrigin, peerRequest, peerRequestTls, peerSecure, peerUrl, type PeerTls } from "./peer.js";
import type { AppendRequest, AppendResponse, HeartbeatRequest, Member, Operation, OpenBackend, PeerHash, PeerTransport, ProposalResult,
  SnapshotRequest, SnapshotResponse, VoteRequest, VoteResponse } from "./types.js";
import { endPeer, peerTimeout, readPeerFrames, streamPeer, writePeer, type PeerBody } from "./peer-io.js";

const LIMIT = 512 * 1024 * 1024;
const SNAPSHOT_CHUNK = 1024 * 1024;
/** How long a snapshot transfer may stand still. */
const SNAPSHOT_TIMEOUT_MS = 60_000;
const hex = (id: string): string => BigInt(id).toString(16);
async function body(stream: NodeJS.ReadableStream): Promise<Buffer> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of stream as AsyncIterable<Buffer>) {
    size += chunk.length;
    if (size > LIMIT) throw new Error("Raft message is too large");
    chunks.push(Buffer.from(chunk));
  }
  return Buffer.concat(chunks, size);
}

/** Reads the message at the start of a snapshot, and returns the backend after it as it arrives. */
async function splitFrame(stream: AsyncIterable<Buffer>): Promise<{ head: Buffer; rest: AsyncIterable<Buffer> }> {
  const iterator = stream[Symbol.asyncIterator](), chunks: Buffer[] = [];
  let received = 0;
  const readTo = async (size: number): Promise<Buffer> => {
    while (received < size) {
      const next = await iterator.next();
      if (next.done) throw new Error("Invalid Raft snapshot frame");
      chunks.push(next.value);
      received += next.value.length;
    }
    return Buffer.concat(chunks);
  };
  const length = (await readTo(8)).readBigUInt64BE(0);
  if (length > BigInt(LIMIT)) throw new Error("Invalid Raft snapshot length");
  const end = 8 + Number(length), start = await readTo(end);
  return { head: start.subarray(8, end), rest: (async function* () {
    if (start.length > end) yield start.subarray(end);
    for (let next = await iterator.next(); !next.done; next = await iterator.next()) yield next.value;
  })() };
}

interface Exchange {
  accepts: (message: RaftWireMessage) => boolean;
  resolve: (message: RaftWireMessage) => void;
  reject: (error: Error) => void;
  timer: NodeJS.Timeout;
}
function frame(message: RaftWireMessage): Buffer {
  const data = encodeRaftMessage(message), size = Buffer.alloc(8);
  size.writeBigUInt64BE(BigInt(data.length));
  return Buffer.concat([size, data]);
}
function appFrame(message: RaftWireMessage): Buffer {
  const data = frame(message);
  return Buffer.concat([Buffer.from([2]), data]);
}

export class EtcdPeerTransport implements PeerTransport {
  private raft!: Raft;
  private readonly exchanges = new Map<string, Exchange>();
  private readonly remotes = new Map<string, string[]>();
  private readonly streams = new Map<string, http.ServerResponse>();
  private readonly readers = new Map<string, { request: http.ClientRequest; urls: string }>();
  private readonly readerOffsets = new Map<string, number>();
  private stopped = false;
  private readonly localUrls: string[];
  private readonly readTimeout: number;
  private readonly writeTimeout: number;
  private readonly reportTlsError: ReturnType<typeof peerTlsReporter>;
  private readonly tlsAgent?: PeerHttpsAgent;
  private promoteHandler?: (id: string, token?: string) => Promise<void>;
  constructor(private readonly clusterId: string, private readonly id: string, listen: URL,
    private readonly tls?: PeerTls, private readonly timeout = 3000, private readonly clientTls?: ClientTls,
    private readonly localAddress?: string, timeouts?: { readMs?: number; writeMs?: number },
    private readonly log?: (event: string, fields: Record<string, unknown>) => void) {
    this.localUrls = [peerOrigin(listen)];
    this.readTimeout = peerTimeout(timeouts?.readMs);
    this.writeTimeout = peerTimeout(timeouts?.writeMs);
    this.reportTlsError = peerTlsReporter(log);
    if (!this.tls?.auto && (this.clientTls?.rootCertificates ?? this.tls?.ca)) this.tlsAgent = new PeerHttpsAgent({ keepAlive: true });
  }

  private outgoingTls(url: URL): https.RequestOptions {
    const options = peerRequestTls(this.tls, this.clientTls);
    if (this.tls || this.clientTls) {
      const check = options.checkServerIdentity ?? checkServerIdentity;
      options.checkServerIdentity = (host, certificate) => {
        const error = check(host, certificate);
        if (error) this.reportTlsError(peerIdentityError(error, host, certificate), host);
        return error;
      };
    }
    return { ...options, ...(this.tlsAgent && peerSecure(url) ? { agent: this.tlsAgent } : {}),
      ...(this.localAddress ? { localAddress: this.localAddress } : {}) };
  }

  attach(raft: Raft): void { this.raft = raft; }
  onPromote(handler: (id: string, token?: string) => Promise<void>): void { this.promoteHandler = handler; }
  async promote(id: string, token?: string): Promise<void> {
    if (!this.promoteHandler) throw new Error("Member promotion is unavailable");
    await this.promoteHandler(id, token);
  }
  localId(): string { return this.id; }
  private openReader(member: Member): void {
    if (this.stopped || !member.peerUrls.length) return;
    const urls = member.peerUrls.join("\n"), existing = this.readers.get(member.id);
    if (existing?.urls === urls) return;
    existing?.request.destroy();
    const offset = this.readerOffsets.get(member.id) ?? 0;
    this.readerOffsets.set(member.id, (offset + 1) % member.peerUrls.length);
    const url = peerUrl(member.peerUrls[offset % member.peerUrls.length]!);
    if (peerSecure(url) && !this.tls) return;
    const request = peerGet(url, { ...this.outgoingTls(url), path: "/raft/stream/message/" + hex(this.id),
      headers: { ...this.headers(), "x-raft-to": hex(member.id) } }, (response) => {
      if (response.statusCode !== 200 || response.headers["x-etcd-cluster-id"] !== hex(this.clusterId)) {
        response.destroy(); return;
      }
      void readPeerFrames(response, (data) => {
        if (this.stopped || this.member(member.id)?.peerUrls.join("\n") !== urls) { request.destroy(); return; }
        const message = decodeRaftMessage(data);
        if (message.type === M.Heartbeat && message.from === "0" && message.to === "0") return;
        void this.receive(message, member.id, member.peerUrls).catch((error: Error) => {
          this.log?.("peer.stream_unavailable", { memberId: member.id, error: error.message });
          response.destroy();
        });
      }).catch((error: Error) => {
        this.log?.("peer.stream_unavailable", { memberId: member.id, error: error.message });
        response.destroy();
      });
    });
    this.readers.set(member.id, { request, urls });
    request.setTimeout(this.readTimeout, () => request.destroy(new Error("Raft stream timed out")));
    request.on("error", () => {});
    request.once("close", () => { if (this.readers.get(member.id)?.request === request) this.readers.delete(member.id); });
  }
  async probe(member: Member, signal: AbortSignal): Promise<void> {
    this.openReader(member);
    for (const address of member.peerUrls) {
      try {
        const url = peerUrl(address);
        if (peerSecure(url) && !this.tls) throw new Error("Peer TLS credentials are required");
        await new Promise<void>((resolve, reject) => {
          const request = peerGet(url, {
            ...this.outgoingTls(url), path: "/raft/probing", signal,
          }, (response) => {
            response.resume();
            response.once("error", reject);
            response.once("end", () => response.statusCode === 200 ? resolve() : reject(new Error("Peer unavailable")));
          });
          request.setTimeout(this.readTimeout, () => request.destroy(new Error("Peer probe timed out")));
          request.once("error", reject);
        });
        return;
      } catch { if (signal.aborted) throw new Error("Peer probe cancelled"); }
    }
    throw new Error("Peer unavailable");
  }

  versions(): { etcdserver: string; etcdcluster: string; storage: string } {
    const { cluster, storage } = this.raft.state.versions;
    return { etcdserver: "3.7.0", etcdcluster: cluster, storage };
  }
  async downgradeEnabled(): Promise<boolean> {
    await this.raft.linearizeLocal();
    return this.raft.state.versions.downgrade?.enabled ?? false;
  }
  async hashKV(revision: bigint): Promise<PeerHash> {
    const mvcc = this.raft.state.mvcc, current = mvcc.revision.toString();
    return { revision: current, ...await mvcc.hash(revision) };
  }
  async peerHash(member: Member, revision: bigint): Promise<PeerHash> {
    for (const address of member.peerUrls) {
      try {
        const url = peerUrl(address);
        if (peerSecure(url) && !this.tls) throw new Error("Peer TLS credentials are required");
        return await new Promise<PeerHash>((resolve, reject) => {
          const data = Buffer.from(`{"revision":${revision}}`);
          const request = peerRequest(url, {
            ...this.outgoingTls(url), method: "GET", path: "/members/hashkv", headers: {
              "content-type": "application/json", "content-length": data.length, "x-etcd-cluster-id": hex(this.clusterId),
            },
          }, (response) => {
            if (response.statusCode !== 200) { response.resume(); reject(new Error("Peer hash unavailable")); return; }
            void body(response).then((bytes) => {
              const result = JSON.parse(bytes.toString().replace(/("(?:revision|compact_revision|hash_revision)"\s*:\s*)(-?\d+)/g,
                '$1"$2"')) as { header?: { revision?: string }; hash?: number; compact_revision?: string; hash_revision?: string };
              if (!result.header?.revision || !result.compact_revision || !result.hash_revision ||
                !Number.isInteger(result.hash) || result.hash! < 0 || result.hash! > 0xffffffff) throw new Error("Invalid peer hash");
              resolve({ revision: result.header.revision, hash: result.hash!, compact_revision: result.compact_revision,
                hash_revision: result.hash_revision });
            }).catch(reject);
          });
          request.setTimeout(this.readTimeout, () => request.destroy(new Error("Peer hash timed out")));
          request.once("error", reject); request.end(data);
        });
      } catch { /* Try the next peer URL. */ }
    }
    throw new Error("Peer hash unavailable");
  }
  async memberVersion(member: Member): Promise<string> {
    for (const address of member.peerUrls) {
      try {
        const url = peerUrl(address);
        if (peerSecure(url) && !this.tls) throw new Error("Peer TLS credentials are required");
        const version = await new Promise<string>((resolve, reject) => {
          const request = peerGet(url, { ...this.outgoingTls(url), path: "/version" }, (response) => {
            if (response.statusCode !== 200) { response.resume(); reject(new Error("Peer version unavailable")); return; }
            void body(response).then((data) => {
              const result = JSON.parse(data.toString()) as { etcdserver?: string };
              if (!result.etcdserver) throw new Error("Peer version unavailable");
              resolve(result.etcdserver);
            }).catch(reject);
          });
          request.setTimeout(this.readTimeout, () => request.destroy(new Error("Peer version timed out")));
          request.once("error", reject);
        });
        return version;
      } catch { /* Try the next peer URL. */ }
    }
    throw new Error("Peer version unavailable");
  }
  async leaseRequest(path: string, data: Buffer): Promise<{ status: number; data: Buffer }> {
    const member = this.member(this.raft.leaderId ?? "");
    if (!member) throw new EtcdError(RpcCode.Unavailable, "etcdserver: no leader");
    for (const address of member.peerUrls) {
      try {
        const url = peerUrl(address);
        if (peerSecure(url) && !this.tls) throw new Error("Peer TLS credentials are required");
        return await new Promise((resolve, reject) => {
          const request = peerRequest(url, {
            ...this.outgoingTls(url), method: "POST", path, headers: { "content-type": "application/protobuf", "content-length": data.length },
          }, (response) => {
            void body(response).then((bytes) => resolve({ status: response.statusCode ?? 500, data: bytes }), reject);
          });
          request.setTimeout(this.readTimeout, () => request.destroy(new Error("Lease request timed out")));
          request.once("error", reject); endPeer(request, data, this.writeTimeout);
        });
      } catch { /* Try the next peer URL. */ }
    }
    throw new EtcdError(RpcCode.Unavailable, "etcdserver: peer unavailable");
  }
  async serveLease(path: string, data: Buffer): Promise<{ status: number; data: Buffer }> {
    try {
      if (path === "/leases") {
        const request = decodeMessage("etcdserverpb.LeaseKeepAliveRequest", data);
        const ttl = await this.raft.renewPeerLease(request.ID ?? "0");
        return ttl === "0" ? { status: 404, data: Buffer.alloc(0) } : { status: 200,
          data: encodeMessage("etcdserverpb.LeaseKeepAliveResponse", { ID: request.ID, TTL: ttl }) };
      }
      const request = decodeMessage("etcdserverpb.LeaseTimeToLiveRequest", wireBytes(readFields(data), 1));
      const result = await this.raft.accept({ kind: "leaseTtl", id: request.ID ?? "0" });
      const ttl = result.value as { ttl: string; granted: string };
      if (ttl.granted === "0") return { status: 404, data: Buffer.alloc(0) };
      const keys = request.keys ? this.raft.state.mvcc.leaseKeys(int64(request.ID)) : [];
      const response = encodeMessage("etcdserverpb.LeaseTimeToLiveResponse", { header: {}, ID: request.ID,
        TTL: ttl.ttl, grantedTTL: ttl.granted, keys });
      return { status: 200, data: encodeBytes(1, response) };
    } catch { return { status: 400, data: Buffer.alloc(0) }; }
  }
  private headers(): Record<string, string> {
    return { "content-type": "application/protobuf", "x-server-from": hex(this.id), "x-server-version": "3.7.0",
      "x-min-cluster-version": "3.0.0", "x-etcd-cluster-id": hex(this.clusterId),
      "x-peerurls": (this.member(this.id)?.peerUrls ?? this.localUrls).join(",") };
  }
  private member(id: string): Member | undefined { return this.raft.configuration.members.find((m) => m.id === id); }
  private async post(id: string, message: RaftWireMessage): Promise<void> {
    const keys = message.type === M.App ? ["app:" + id, "message:" + id] : ["message:" + id];
    for (const key of keys) {
      const stream = this.streams.get(key);
      if (!stream || stream.destroyed || stream.writableLength >= 16 * 1024 * 1024) continue;
      try {
        const data = key.startsWith("app:") ? appFrame(message) : frame(message);
        await writePeer(stream, data, this.writeTimeout);
        return;
      } catch { if (this.streams.get(key) === stream) this.streams.delete(key); }
    }
    return this.postData(id, "/raft", encodeRaftMessage(message), "application/protobuf");
  }
  attachStream(id: string, response: http.ServerResponse, app: boolean): void {
    if (!this.member(id)) throw new Error("Unknown Raft stream peer");
    const key = (app ? "app:" : "message:") + id;
    this.streams.get(key)?.destroy();
    this.streams.set(key, response);
    response.writeHead(200, { "content-type": "application/octet-stream", "x-server-version": "3.7.0",
      "x-etcd-cluster-id": hex(this.clusterId) });
    response.flushHeaders();
    const heartbeat = app ? Buffer.from([0]) : frame(raftMessage({ type: M.Heartbeat, from: "0", to: "0" }));
    void writePeer(response, heartbeat, this.writeTimeout).catch(() => response.destroy());
    const timer = setInterval(() => {
      if (!response.destroyed && response.writableLength < 16 * 1024 * 1024) {
        void writePeer(response, heartbeat, this.writeTimeout).catch(() => response.destroy());
      }
    }, 1000);
    timer.unref();
    response.once("close", () => { clearInterval(timer); if (this.streams.get(key) === response) this.streams.delete(key); });
  }
  membersJson(): string {
    return "[" + this.raft.configuration.members.map((m) => memberContext(m).toString()).join(",") + "]";
  }
  private async postData(id: string, path: string, data: Buffer | PeerBody, contentType: string): Promise<void> {
    const urls = this.member(id)?.peerUrls ?? this.remotes.get(id);
    if (!urls?.length) throw new EtcdError(RpcCode.Unavailable, "etcdserver: peer unavailable");
    for (const address of urls) {
      try {
        const url = peerUrl(address);
        if (peerSecure(url) && !this.tls) throw new Error("Peer TLS credentials are required");
        await new Promise<void>((resolve, reject) => {
          const request = peerRequest(url, {
            ...this.outgoingTls(url), method: "POST", path, headers: { ...this.headers(), "content-type": contentType, "content-length": data.length },
          }, (response) => {
            response.resume();
            response.once("end", () => response.statusCode === 204 ? resolve() : reject(new Error("Raft peer returned " + response.statusCode)));
          });
          request.setTimeout(path === "/raft/snapshot" ? Math.max(SNAPSHOT_TIMEOUT_MS, this.readTimeout) : this.readTimeout,
            () => request.destroy(new Error("Raft peer timed out")));
          request.once("error", reject);
          if (Buffer.isBuffer(data)) endPeer(request, data, this.writeTimeout);
          else void streamPeer(request, data, this.writeTimeout);
        });
        return;
      } catch (error) {
        this.log?.("peer.request_unavailable", { memberId: id, address, path,
          error: error instanceof Error ? error.message : String(error) });
      }
    }
    throw new EtcdError(RpcCode.Unavailable, "etcdserver: peer unavailable");
  }

  private exchange(key: string, message: RaftWireMessage, accepts: Exchange["accepts"], send?: () => Promise<void>, timeout = this.timeout): Promise<RaftWireMessage> {
    if (this.exchanges.has(key)) throw new Error("Duplicate Raft exchange");
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.exchanges.delete(key);
        reject(new EtcdError(RpcCode.Unavailable, "etcdserver: peer unavailable"));
      }, timeout);
      timer.unref();
      this.exchanges.set(key, { accepts, resolve, reject, timer });
      void (send ? send() : this.post(message.to, message)).catch((error: Error) => this.fail(key, error));
    });
  }
  private fail(key: string, error: Error): void {
    const pending = this.exchanges.get(key);
    if (!pending) return;
    clearTimeout(pending.timer); this.exchanges.delete(key); pending.reject(error);
  }
  private settle(key: string, message: RaftWireMessage): void {
    const pending = this.exchanges.get(key);
    if (!pending || !pending.accepts(message)) return;
    clearTimeout(pending.timer); this.exchanges.delete(key); pending.resolve(message);
  }
  async vote(member: Member, request: VoteRequest): Promise<VoteResponse> {
    const message = raftMessage({ type: request.preVote ? M.PreVote : M.Vote, to: member.id, from: this.id, term: request.term,
      index: request.lastIndex, logTerm: request.lastTerm, context: request.transfer ? Buffer.from("CampaignTransfer") : Buffer.alloc(0) });
    const key = request.preVote ? `prevote:${member.id}` : `vote:${member.id}:${request.term}`;
    if (request.preVote) this.fail(key, new Error("A newer pre vote is in progress"));
    const response = await this.exchange(key, message, (r) => r.reject || r.term >= request.term);
    return { term: response.term, granted: !response.reject };
  }
  async append(member: Member, request: AppendRequest): Promise<AppendResponse> {
    const message = raftMessage({ type: M.App, to: member.id, from: this.id, term: request.term,
      index: request.previousIndex, logTerm: request.previousTerm, commit: request.commitIndex, entries: request.entries.map(encodeLogEntry) });
    const response = await this.exchange(`app:${member.id}`, message, (r) => r.term > request.term || r.term === request.term &&
      (r.reject ? r.index === request.previousIndex : r.index >= request.previousIndex + request.entries.length));
    return { term: response.term, success: !response.reject, nextIndex: response.reject ? response.rejectHint + 1 : response.index + 1 };
  }
  async heartbeat(member: Member, request: HeartbeatRequest): Promise<number> {
    const context = randomBytes(16);
    const message = raftMessage({ type: M.Heartbeat, to: member.id, from: request.leaderId,
      term: request.term, commit: request.commitIndex, context });
    const result = await this.exchange(`heartbeat:${context.toString("hex")}`, message,
      (response) => response.type === M.HeartbeatResp && response.term >= request.term);
    return result.term;
  }
  async snapshot(member: Member, request: SnapshotRequest): Promise<SnapshotResponse> {
    const head = ({ index, term, configuration }: Pick<OpenBackend, "index" | "term" | "configuration">, clusterVersion?: string): Buffer => frame(
      raftMessage({ type: M.Snap, to: member.id, from: this.id, term: request.term, snapshot: {
        data: membershipSnapshot(configuration, clusterVersion), index, term,
        configuration: { voters: configuration.members.filter((m) => !m.learner).map((m) => m.id),
          learners: configuration.members.filter((m) => m.learner).map((m) => m.id), votersOutgoing: [], learnersNext: [], autoLeave: false },
      } }));
    if (request.open) {
      const backend = await request.open(), { view } = backend;
      try {
        const start = head(backend, backend.clusterVersion);
        await this.postData(member.id, "/raft/snapshot", { length: start.length + view.size, async *chunks() {
          yield start;
          for (let offset = 0; offset < view.size; offset += SNAPSHOT_CHUNK) yield await view.read(offset, Math.min(SNAPSHOT_CHUNK, view.size - offset));
        } }, "application/octet-stream");
      } finally { view.close(); }
      return { term: request.term, index: backend.index };
    }
    const snapshot = request.snapshot ?? request.full!();
    await this.postData(member.id, "/raft/snapshot", Buffer.concat([head(snapshot, snapshot.state.versions?.cluster), exportEtcdSnapshot(snapshot)]),
      "application/octet-stream");
    return { term: request.term, index: snapshot.index };
  }
  async timeoutNow(member: Member, term: number, leaderId: string): Promise<void> {
    await this.post(member.id, raftMessage({ type: M.TimeoutNow, to: member.id, from: leaderId, term }));
  }
  async forward(member: Member, operation: Operation): Promise<ProposalResult> {
    if (operation.kind === "leaseTtl") {
      const request = encodeBytes(1, encodeMessage("etcdserverpb.LeaseTimeToLiveRequest", { ID: operation.id }));
      const response = await this.leaseRequest("/leases/internal", request);
      if (response.status === 404) return { index: this.raft.appliedIndex, value: { ttl: "-1", granted: "0" } };
      if (response.status !== 200) throw new EtcdError(RpcCode.Unavailable, "etcdserver: lease lookup failed");
      const ttl = decodeMessage("etcdserverpb.LeaseTimeToLiveResponse", wireBytes(readFields(response.data), 1));
      return { index: this.raft.appliedIndex, value: { ttl: ttl.TTL ?? "0", granted: ttl.grantedTTL ?? "0" } };
    }
    if (operation.kind === "transfer") {
      await this.post(member.id, raftMessage({ type: M.TransferLeader, from: operation.target, to: member.id }));
      return { index: this.raft.appliedIndex, value: undefined };
    }
    if (operation.kind === "apply" && operation.entry.command.kind === "barrier") {
      const context = randomBytes(16), key = `read:${context.toString("hex")}`;
      const message = raftMessage({ type: M.ReadIndex, to: member.id, from: this.id,
        entries: [{ type: 0, term: 0, index: 0, data: context }] });
      const response = await this.exchange(key, message, () => true);
      return { index: response.index, value: { revision: this.raft.state.mvcc.revision.toString() } };
    }
    if (operation.kind === "apply" && operation.entry.command.kind === "leaseRenew") {
      const id = operation.entry.command.id;
      const response = await this.leaseRequest("/leases", encodeMessage("etcdserverpb.LeaseKeepAliveRequest", { ID: id }));
      if (response.status === 404) return { index: this.raft.appliedIndex, value: "0" };
      if (response.status !== 200) throw new EtcdError(RpcCode.Unavailable, "etcdserver: lease renewal failed");
      const renewal = decodeMessage("etcdserverpb.LeaseKeepAliveResponse", response.data);
      if (renewal.ID !== id) throw new EtcdError(RpcCode.Unavailable, "etcdserver: lease renewal failed");
      return { index: this.raft.appliedIndex, value: renewal.TTL ?? "0" };
    }
    if (operation.kind === "membership" && operation.change.kind === "promote") {
      const id = operation.change.id;
      const address = peerUrl(member.peerUrls[0]!);
      await new Promise<void>((resolve, reject) => {
        const request = peerRequest(address, {
          ...this.outgoingTls(address), method: "POST", path: "/members/promote/" + id,
          headers: operation.token ? { authorization: operation.token } : {},
        }, (response) => {
          void body(response).then((bytes) => {
            if (response.statusCode === 200) { resolve(); return; }
            const message = bytes.toString();
            if (response.statusCode === 404) reject(new EtcdError(RpcCode.NotFound, "etcdserver: member not found"));
            else if (response.statusCode === 408) reject(new EtcdError(RpcCode.Unavailable, "etcdserver: request timed out"));
            else if (response.statusCode === 412 && message.includes("can only promote a learner member which is in sync with leader")) {
              reject(new EtcdError(RpcCode.FailedPrecondition, "etcdserver: can only promote a learner member which is in sync with leader"));
            } else if (response.statusCode === 412 && message.includes("can only promote a learner member")) {
              reject(new EtcdError(RpcCode.FailedPrecondition, "etcdserver: can only promote a learner member"));
            } else reject(new EtcdError(RpcCode.Unknown, `member promote: unknown error(${message})`));
          }, reject);
        });
        request.setTimeout(this.readTimeout, () => request.destroy(new Error("Member promotion timed out")));
        request.once("error", reject); request.end();
      });
      await this.raft.linearizeLocal();
      return { index: this.raft.appliedIndex, value: this.raft.configuration };
    }
    const id = ((randomBytes(8).readBigUInt64BE() & ((1n << 63n) - 1n)) || 1n).toString();
    const wire = this.raft.prepareWireOperation(operation, id);
    const result = this.raft.waitForRequest(id);
    const message = raftMessage({ type: M.Prop, to: member.id, from: this.id,
      entries: [{ type: wire.type, data: wire.data, index: 0, term: 0 }] });
    try { await this.post(member.id, message); }
    catch (error) { this.raft.cancelRequest(id, error as Error); }
    return result;
  }

  /**
   * Writes the backend of a snapshot to a file next to the current one. Returns whether the member still needs it.
   * The message comes first in the body, and `backend` has what follows it.
   */
  async receiveBackend(message: RaftWireMessage, backend: AsyncIterable<Buffer>): Promise<boolean> {
    const { index } = message.snapshot!;
    if (!this.raft.needsSnapshot(message.term, index)) { for await (const _ of backend) { /* The sender finishes first. */ } return false; }
    const path = this.raft.stagedPath(index), temp = `${path}.tmp${randomBytes(4).toString("hex")}`, file = await open(temp, "wx", 0o600);
    try {
      try {
        for await (const chunk of backend) await file.writeFile(chunk);
        if (this.raft.syncFiles) await file.sync();
      } finally { await file.close(); }
      await rename(temp, path);
    } catch (error) { await unlink(temp).catch(() => {}); throw error; }
    return true;
  }

  async receive(message: RaftWireMessage, sender: string, peerUrls: string[], backend?: AsyncIterable<Buffer>): Promise<void> {
    if (message.to !== this.id || !this.member(sender) || !this.member(message.from)) throw new Error("Invalid Raft destination");
    if (peerUrls.length) this.remotes.set(sender, peerUrls.map((url) => peerOrigin(peerUrl(url))));
    const reply = (response: RaftWireMessage) => {
      void this.post(response.to, response).catch(() => {});
    };
    const response = (type: M, fields: Partial<RaftWireMessage> = {}) =>
      raftMessage({ type, to: message.from, from: this.id, ...fields });
    switch (message.type) {
      case M.Vote: case M.PreVote: {
        const request = { term: message.term, candidateId: message.from, lastIndex: message.index, lastTerm: message.logTerm,
          transfer: message.context.equals(Buffer.from("CampaignTransfer")) };
        const vote = message.type === M.Vote ? await this.raft.receiveVote(request) : this.raft.receivePreVote(request);
        reply(response(message.type === M.Vote ? M.VoteResp : M.PreVoteResp, { term: vote.term, reject: !vote.granted }));
        break;
      }
      case M.VoteResp: this.settle(`vote:${message.from}:${message.term}`, message); break;
      case M.PreVoteResp: this.settle(`prevote:${message.from}`, message); break;
      case M.App: {
        const entries = message.entries.map((entry) => decodeLogEntry(entry));
        const result = await this.raft.receiveAppend({ term: message.term, leaderId: message.from, previousIndex: message.index,
          previousTerm: message.logTerm, entries, commitIndex: message.commit });
        reply(response(M.AppResp, { term: result.term, reject: !result.success,
          index: result.success ? result.nextIndex - 1 : message.index, rejectHint: result.success ? 0 : Math.max(0, result.nextIndex - 1) }));
        break;
      }
      case M.AppResp:
        this.settle(`app:${message.from}`, message);
        break;
      case M.Heartbeat: {
        const term = await this.raft.receiveHeartbeat(message.term, message.from, message.commit);
        reply(response(M.HeartbeatResp, { term, context: message.context }));
        break;
      }
      case M.HeartbeatResp:
        if (message.context.length) this.settle(`heartbeat:${message.context.toString("hex")}`, message);
        break;
      case M.Prop: this.raft.receiveProposal(message.entries); break;
      case M.ReadIndex: {
        void this.raft.readIndex().then((index) => {
          reply(response(M.ReadIndexResp, { index, entries: message.entries }));
        }).catch(() => {});
        break;
      }
      case M.ReadIndexResp: {
        const context = message.entries[0]?.data;
        if (context) this.settle(`read:${context.toString("hex")}`, message);
        break;
      }
      case M.TimeoutNow: this.raft.receiveTimeoutNow(message.term, message.from); break;
      case M.TransferLeader:
        if (this.raft.isLeader) void this.raft.transferLeadership(message.from).catch(() => {});
        break;
      case M.Snap: {
        const snap = message.snapshot;
        if (!snap || !backend) throw new Error("Etcd snapshot backend is missing");
        await this.receiveBackend(message, backend);
        const result = await this.raft.receiveSnapshot({ term: message.term, leaderId: message.from,
          snapshot: { index: snap.index, term: snap.term }, membership: snap.configuration });
        reply(response(M.AppResp, { term: result.term, index: result.index }));
        break;
      }
      default: break;
    }
  }
  close(): void {
    this.stopped = true;
    for (const reader of this.readers.values()) reader.request.destroy();
    this.readers.clear();
    this.readerOffsets.clear();
    this.tlsAgent?.destroy();
    for (const key of [...this.exchanges.keys()]) this.fail(key, new Error("Raft peer transport closed"));
    for (const stream of this.streams.values()) stream.destroy();
    this.streams.clear();
  }
}

export class EtcdPeerListener {
  private readonly server: http.Server | https.Server;
  private readonly destroyConnections: () => void;
  constructor(private readonly transport: EtcdPeerTransport, private readonly url: URL,
    private readonly clusterId: string, tls?: PeerTls, private readonly reusePort = false, readTimeoutMs?: number,
    log?: (event: string, fields: Record<string, unknown>) => void) {
    const handler = (request: http.IncomingMessage, response: http.ServerResponse) => {
      void this.handle(request, response).catch(() => {
        if (!response.headersSent) response.writeHead(400);
        response.end();
      });
    };
    const options: TlsOptions = { ...tls, requestCert: !tls?.auto && Boolean(tls?.ca || tls?.clientCertAuth),
      rejectUnauthorized: !tls?.ca || Boolean(tls.auto) };
    this.server = peerSecure(url) ? https.createServer(options, handler) : http.createServer(handler);
    this.destroyConnections = trackConnections(this.server);
    if (peerSecure(url) && tls) {
      const report = peerTlsReporter(log);
      (this.server as https.Server).prependListener("secureConnection", (socket: TLSSocket) => {
        if (tls.ca && !tls.auto) {
          const error = verifyPeerClient(socket, tls.ca);
          if (error) { report(error, socket.remoteAddress); socket.destroy(); return; }
        }
        acceptPeerCertificate(socket, tls, (error) => report(error, socket.remoteAddress));
      });
      (this.server as https.Server).on("tlsClientError", (error, socket) => report(error, socket.remoteAddress));
    }
    this.server.requestTimeout = 0;
    this.server.setTimeout(peerTimeout(readTimeoutMs), (socket) => socket.destroy());
  }
  private async handle(request: http.IncomingMessage, response: http.ServerResponse): Promise<void> {
    response.setHeader("x-etcd-cluster-id", hex(this.clusterId));
    response.setHeader("x-server-version", "3.7.0");
    const path = request.url ?? "";
    if (request.method === "GET" && path === "/version") {
      response.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(this.transport.versions())); return;
    }
    if (request.method === "GET" && path === "/downgrade/enabled") {
      response.writeHead(200, { "content-type": "text/plain" }).end(String(await this.transport.downgradeEnabled())); return;
    }
    if (request.method === "GET" && path === "/members") {
      response.writeHead(200, { "content-type": "application/json" }).end(this.transport.membersJson()); return;
    }
    if (path === "/members/hashkv") {
      if (request.method !== "GET") { response.writeHead(405, { allow: "GET" }).end("Method Not Allowed"); return; }
      const cluster = request.headers["x-etcd-cluster-id"];
      if (cluster && cluster !== hex(this.clusterId)) { response.writeHead(412).end("cluster ID mismatch"); return; }
      try {
        const data = (await body(request)).toString();
        const input = JSON.parse(data) as { revision?: string | number };
        const revision = int64(/"revision"\s*:\s*(-?\d+)/.exec(data)?.[1] ?? input.revision);
        const hash = await this.transport.hashKV(revision);
        response.writeHead(200, { "content-type": "application/json" }).end(
          `{"header":{"revision":${hash.revision}},"hash":${hash.hash},"compact_revision":${hash.compact_revision},"hash_revision":${hash.hash_revision}}`);
      } catch (error) {
        response.writeHead(400).end(error instanceof Error ? error.message : "Invalid hash request");
      }
      return;
    }
    if (request.method === "POST" && (path === "/leases" || path === "/leases/internal")) {
      const result = await this.transport.serveLease(path, await body(request));
      response.writeHead(result.status, { "content-type": "application/protobuf" }).end(result.data); return;
    }
    const promote = /^\/members\/promote\/(\d{1,20})$/.exec(path);
    if (request.method === "POST" && promote) {
      try {
        await this.transport.promote(promote[1]!, request.headers.authorization);
        response.writeHead(200, { "content-type": "application/json" }).end(this.transport.membersJson());
      } catch (error) {
        const code = error instanceof EtcdError ? error.status : RpcCode.Unknown;
        response.writeHead(code === RpcCode.NotFound ? 404 : code === RpcCode.FailedPrecondition ? 412 : 403)
          .end(error instanceof Error ? error.message : "Member promotion failed");
      }
      return;
    }
    if (request.method === "GET" && path === "/raft/probing") {
      response.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ OK: true, Now: new Date().toISOString() }) + "\n");
      return;
    }
    const stream = /^\/raft\/stream\/(message|msgapp)\/([0-9a-f]{1,16})$/.exec(path);
    if (request.method === "GET" && stream) {
      if (request.headers["x-etcd-cluster-id"] !== hex(this.clusterId) || request.headers["x-raft-to"] !== hex(this.transportId())) {
        response.writeHead(412).end("cluster ID mismatch"); return;
      }
      const from = request.headers["x-server-from"];
      if (from !== stream[2]) throw new Error("Invalid Raft stream sender");
      this.transport.attachStream(BigInt("0x" + from).toString(), response, stream[1] === "msgapp"); return;
    }
    if (request.method !== "POST" || path !== "/raft" && path !== "/raft/snapshot") { response.writeHead(404).end(); return; }
    if (request.headers["x-etcd-cluster-id"] !== hex(this.clusterId)) { response.writeHead(412).end("cluster ID mismatch"); return; }
    const from = request.headers["x-server-from"], urls = request.headers["x-peerurls"];
    if (typeof from !== "string" || !/^[0-9a-f]{1,16}$/.test(from)) throw new Error("Invalid Raft sender");
    let message: RaftWireMessage, backend: AsyncIterable<Buffer> | undefined;
    if (path === "/raft/snapshot") {
      // Nothing arrives while the snapshot goes to the disk, and that can take longer than other requests.
      request.socket.setTimeout(Math.max(SNAPSHOT_TIMEOUT_MS, this.server.timeout));
      const { head, rest } = await splitFrame(request);
      message = decodeRaftMessage(head); backend = rest;
      if (message.type !== M.Snap) throw new Error("Invalid Raft snapshot message");
    } else message = decodeRaftMessage(await body(request));
    await this.transport.receive(message, BigInt("0x" + from).toString(), typeof urls === "string" ? urls.split(",") : [], backend);
    response.writeHead(204).end();
  }
  private transportId(): string { return this.transport.localId(); }
  listen(): Promise<void> {
    return new Promise((resolve, reject) => {
      this.server.once("error", reject);
      listenPeer(this.server, this.url, () => {
        this.server.off("error", reject); resolve();
      }, this.reusePort);
    });
  }
  close(): Promise<void> {
    this.transport.close();
    return new Promise((resolve) => {
      this.server.close(() => resolve());
      this.destroyConnections();
      this.server.closeAllConnections();
    });
  }
}
