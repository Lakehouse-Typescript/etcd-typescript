import { Raft, type RaftOptions } from "../raft/node.js";
import { HttpPeerTransport, PeerListener, peerOrigin, peerSecure, peerUrl, type PeerTls } from "../raft/peer.js";
import { EtcdPeerListener, EtcdPeerTransport } from "../raft/etcd-peer.js";
import type { NodeIdentity, PeerTransport } from "../raft/types.js";
import { clientUrl, identityFor, type ClusterOptions } from "./config.js";
import { GrpcServer, type ClientTlsOptions } from "./grpc.js";
import { GatewayServer } from "./gateway.js";
import { RpcRouter } from "./rpc.js";
import type { ClientTls } from "../client/endpoint.js";
import { discoverIdentity } from "./discovery.js";
import { AutoCompactor, compactionSettings, type CompactionMode } from "./compactor.js";
import { selfSignedTls } from "./self-cert.js";
import { memberLocalAddress, resolveFeatures, type FeatureOverrides } from "./features.js";
import { IntegrityMonitor } from "./integrity.js";
import { unixAddress } from "../protocol/address.js";
import { validateCertificateRestrictions } from "../core/revocation.js";
import { storedWalIdentity } from "../storage/wal.js";
import { tlsPolicy } from "../core/tls-policy.js";
import type { GatewayAccessOptions } from "./gateway.js";
import { join } from "node:path";
import { acquireProfiler, releaseProfiler } from "./profiling.js";
import { ClientReadiness } from "./readiness.js";
import { ServerTracing, type DistributedTracingOptions } from "./tracing.js";

export type { ClientTlsOptions } from "./grpc.js";
export type { PeerTls } from "../raft/peer.js";
export { restoreSnapshot } from "./restore.js";
export { resolveBootstrap } from "./bootstrap.js";
export type { DiscoveryOptions } from "./bootstrap.js";
export type { RestoreOptions } from "./restore.js";
export type { AuthTokenOptions, JwtSignMethod } from "../core/tokens.js";
export type { FeatureGates, FeatureOverrides } from "./features.js";
export type { DistributedTracingOptions } from "./tracing.js";

export interface ServerOptions extends ClusterOptions, GatewayAccessOptions {
  dataDir: string;
  walDir?: string;
  listenClientUrls?: readonly string[];
  listenClientHttpUrls?: readonly string[];
  listenMetricsUrls?: readonly string[];
  advertiseClientUrls?: readonly string[];
  listenGatewayUrl?: string;
  enableGrpcGateway?: boolean;
  joining?: boolean;
  forceNewCluster?: boolean;
  identity?: NodeIdentity;
  peerSecret?: Buffer;
  peerProtocol?: "etcd" | "native";
  clientTls?: ClientTlsOptions;
  peerTls?: PeerTls;
  peerClientTls?: ClientTls;
  peerServerName?: string;
  autoTls?: boolean;
  peerAutoTls?: boolean;
  selfSignedCertValidityYears?: number;
  heartbeatMs?: number;
  preVote?: boolean;
  initialElectionTickAdvance?: boolean;
  downgradeCheckTimeMs?: number;
  electionMinMs?: number;
  electionMaxMs?: number;
  snapshotCount?: number;
  snapshotCatchupEntries?: number;
  backendBatchIntervalMs?: number;
  backendBatchLimit?: number;
  unsafeNoFsync?: boolean;
  memoryMlock?: boolean;
  freelistType?: RaftOptions["freelistType"];
  bootstrapDefragThresholdMegabytes?: number;
  compactionBatchLimit?: number;
  compactionSleepIntervalMs?: number;
  warningApplyDurationMs?: number;
  warningUnaryRequestDurationMs?: number;
  metrics?: string;
  tracing?: DistributedTracingOptions;
  socketReusePort?: boolean;
  socketReuseAddress?: boolean;
  raftReadTimeoutMs?: number;
  raftWriteTimeoutMs?: number;
  requestTimeoutMs?: number;
  grpcKeepAliveIntervalMs?: number;
  grpcKeepAliveTimeoutMs?: number;
  grpcKeepAliveMinTimeMs?: number;
  grpcMaxConcurrentStreams?: number;
  tlsMinVersion?: string;
  tlsMaxVersion?: string;
  cipherSuites?: readonly string[];
  maxRequestBytes?: number;
  maxTxnOps?: number;
  maxSnapshots?: number;
  maxWals?: number;
  maxLearners?: number;
  strictReconfigCheck?: boolean;
  quotaBackendBytes?: number;
  leaseCheckpoint?: boolean;
  leaseCheckpointIntervalMs?: number;
  featureGates?: FeatureOverrides;
  corruptCheckIntervalMs?: number;
  compactHashCheckIntervalMs?: number;
  authToken?: RaftOptions["authToken"];
  bcryptCost?: number;
  autoCompactionMode?: CompactionMode;
  autoCompactionRetention?: string;
  watchProgressNotifyIntervalMs?: number;
  log?: RaftOptions["log"];
}

export interface ServerStatus {
  memberId: string;
  clusterId: string;
  leaderId: string | null;
  role: "follower" | "candidate" | "leader";
  term: number;
  revision: string;
}

export class EtcdServer {
  private readonly readiness = new ClientReadiness();
  private readonly raft: Raft;
  private readonly peers: Array<PeerListener | EtcdPeerListener>;
  private readonly grpc: GrpcServer;
  private readonly gateways: GatewayServer[];
  private readonly compactor: AutoCompactor | undefined;
  private readonly integrity: IntegrityMonitor;
  private readonly clients: string[];
  private readonly name: string;
  private readonly log: NonNullable<ServerOptions["log"]>;
  private startPromise: Promise<void> | undefined;
  private closePromise: Promise<void> | undefined;
  private stopPromise: Promise<void> | undefined;
  private announceTimer: NodeJS.Timeout | undefined;
  private announcing: Promise<void> | undefined;
  private published = false;
  private closing = false;
  private readonly profiling: boolean;
  private readonly snapshotCatchupEntries: number;
  private readonly tracing: ServerTracing;
  private profilerAcquired = false;

  constructor(options: ServerOptions) {
    this.snapshotCatchupEntries = options.snapshotCatchupEntries ?? 5000;
    if (!options.dataDir) throw new Error("A data directory is required");
    this.profiling = options.enablePprof ?? false;
    this.tracing = new ServerTracing(options.tracing);
    const features = resolveFeatures({ ...(options.leaseCheckpoint === undefined ? {} : { LeaseCheckpoint: options.leaseCheckpoint }),
      ...options.featureGates });
    const compaction = compactionSettings(options.autoCompactionMode ?? "periodic", options.autoCompactionRetention ?? "0");
    this.name = options.name ?? "default";
    if (options.listenPeerUrl && options.listenPeerUrls) throw new Error("Choose one peer listener option");
    const peerListens = (options.listenPeerUrls ?? [options.listenPeerUrl ?? "http://127.0.0.1:2380"]).map(peerUrl);
    if (!peerListens.length || new Set(peerListens.map(peerOrigin)).size !== peerListens.length) {
      throw new Error("Peer listen URLs must be nonempty and unique");
    }
    let identity = options.identity ?? identityFor(options);
    if (options.forceNewCluster && !options.identity) {
      const stored = storedWalIdentity(options.walDir || join(options.dataDir, "member", "wal"));
      if (stored) {
        const name = options.name ?? "default";
        const members = identity.genesis.members.map((member) => member.name === name ? { ...member, id: stored.memberId } : member);
        identity = { ...identity, ...stored, genesis: { ...identity.genesis, members } };
      }
    }
    const clients = options.listenClientUrls ?? ["http://127.0.0.1:2379"];
    if (!clients.length) throw new Error("At least one client URL is required");
    const clientHttpUrls = options.listenClientHttpUrls ?? [];
    const listenKey = (address: string): string => {
      const unix = unixAddress(address);
      return unix ? "unix:" + unix.path : clientUrl(address);
    };
    const clientKeys = [...clients, ...clientHttpUrls].map(listenKey);
    if (new Set(clientKeys).size !== clientKeys.length) throw new Error("Client listen URLs must be unique");
    const years = options.selfSignedCertValidityYears === 0 ? 1 : options.selfSignedCertValidityYears ?? 1;
    const policy = tlsPolicy(options.tlsMinVersion, options.tlsMaxVersion, options.cipherSuites);
    const configuredClientTls: ClientTlsOptions | undefined = options.clientTls ??
      (options.autoTls ? selfSignedTls(options.dataDir, "client", [...clients, ...clientHttpUrls, ...(options.listenMetricsUrls ?? [])], years) : undefined);
    const clientTls = configuredClientTls ? { ...configuredClientTls, ...policy,
      certificateAuth: configuredClientTls.certificateAuth ?? configuredClientTls.requireClientCertificate ?? false,
      requireClientCertificate: Boolean(configuredClientTls.ca || configuredClientTls.requireClientCertificate || configuredClientTls.certificateAuth) } : undefined;
    if (!clientTls && (options.listenMetricsUrls ?? []).some((address) => {
      const socket = unixAddress(address);
      return socket ? socket.secure : new URL(address).protocol === "https:";
    })) throw new Error("client TLS key/cert (--cert-file, --key-file) must be provided for metrics secure url");
    const generatedPeer = !options.peerTls && options.peerAutoTls
      ? selfSignedTls(options.dataDir, "peer", peerListens.map((url) => url.toString()), years) : undefined;
    const peerCredentials = options.peerTls ?? (generatedPeer ? { ...generatedPeer, ca: generatedPeer.cert, auto: true } : undefined);
    const configuredPeer = peerCredentials && Object.keys(policy).length ? { ...peerCredentials, ...policy } : peerCredentials;
    const peerTls: PeerTls | undefined = configuredPeer && options.peerServerName
      ? { ...configuredPeer, serverName: options.peerServerName } : configuredPeer;
    validateCertificateRestrictions(clientTls);
    validateCertificateRestrictions(peerTls);
    if (peerListens.some(peerSecure) && !peerTls) throw new Error("Peer TLS credentials are required");
    this.clients = [...(options.advertiseClientUrls ?? clients)].map(clientUrl);
    if (!this.clients.length) throw new Error("At least one advertised client URL is required");
    const protocol = options.peerProtocol ?? "etcd";
    if (protocol !== "etcd" && protocol !== "native") throw new Error("Invalid peer protocol");
    if (protocol === "native" && (identity.genesis.members.length > 1 || options.joining) && !options.peerSecret) {
      throw new Error("A shared peer secret is required for a cluster");
    }
    if (options.peerSecret && options.peerSecret.length < 32) throw new Error("Peer secret must contain at least 32 bytes");
    this.log = options.log ?? (() => {});
    let transport: PeerTransport;
    const proxy: PeerTransport = {
      probe: (member, signal) => transport.probe!(member, signal),
      memberVersion: (member) => transport.memberVersion!(member),
      peerHash: (member, revision) => transport.peerHash(member, revision),
      heartbeat: (member, request) => transport.heartbeat(member, request),
      vote: (member, request) => transport.vote(member, request),
      append: (member, request) => transport.append(member, request),
      snapshot: (member, request) => transport.snapshot(member, request),
      timeoutNow: (member, term, leader) => transport.timeoutNow(member, term, leader),
      forward: (member, operation) => transport.forward(member, operation),
    };
    this.raft = new Raft({
      directory: options.dataDir, identity, transport: proxy, log: this.log,
      ...(options.walDir === undefined ? {} : { walDir: options.walDir }),
      ...(options.joining === undefined ? {} : { joining: options.joining }),
      ...(options.forceNewCluster === undefined ? {} : { forceNewCluster: options.forceNewCluster }),
      ...(options.heartbeatMs === undefined ? {} : { heartbeatMs: options.heartbeatMs }),
      ...(options.preVote === undefined ? {} : { preVote: options.preVote }),
      ...(options.initialElectionTickAdvance === undefined ? {} : { initialElectionTickAdvance: options.initialElectionTickAdvance }),
      ...(options.downgradeCheckTimeMs === undefined ? {} : { downgradeCheckTimeMs: options.downgradeCheckTimeMs }),
      ...(options.electionMinMs === undefined ? {} : { electionMinMs: options.electionMinMs }),
      ...(options.electionMaxMs === undefined ? {} : { electionMaxMs: options.electionMaxMs }),
      ...(options.snapshotCount === undefined ? {} : { snapshotCount: options.snapshotCount }),
      ...(options.snapshotCatchupEntries === undefined ? {} : { snapshotCatchupEntries: options.snapshotCatchupEntries }),
      ...(options.backendBatchIntervalMs === undefined ? {} : { backendBatchIntervalMs: options.backendBatchIntervalMs }),
      ...(options.backendBatchLimit === undefined ? {} : { backendBatchLimit: options.backendBatchLimit }),
      ...(options.unsafeNoFsync === undefined ? {} : { unsafeNoFsync: options.unsafeNoFsync }),
      ...(options.memoryMlock === undefined ? {} : { memoryMlock: options.memoryMlock }),
      ...(options.freelistType === undefined ? {} : { freelistType: options.freelistType }),
      ...(options.bootstrapDefragThresholdMegabytes === undefined ? {} : { bootstrapDefragThresholdMegabytes: options.bootstrapDefragThresholdMegabytes }),
      ...(options.compactionBatchLimit === undefined ? {} : { compactionBatchLimit: options.compactionBatchLimit }),
      ...(options.compactionSleepIntervalMs === undefined ? {} : { compactionSleepIntervalMs: options.compactionSleepIntervalMs }),
      ...(options.warningApplyDurationMs === undefined ? {} : { warningApplyDurationMs: options.warningApplyDurationMs }),
      ...(options.requestTimeoutMs === undefined ? {} : { requestTimeoutMs: options.requestTimeoutMs }),
      ...(options.maxRequestBytes === undefined ? {} : { maxRequestBytes: options.maxRequestBytes }),
      ...(options.maxTxnOps === undefined ? {} : { maxTxnOps: options.maxTxnOps }),
      ...(options.maxSnapshots === undefined ? {} : { maxSnapshots: options.maxSnapshots }),
      ...(options.maxWals === undefined ? {} : { maxWals: options.maxWals }),
      ...(options.maxLearners === undefined ? {} : { maxLearners: options.maxLearners }),
      ...(options.strictReconfigCheck === undefined ? {} : { strictReconfigCheck: options.strictReconfigCheck }),
      ...(options.quotaBackendBytes === undefined ? {} : { quotaBackendBytes: options.quotaBackendBytes }),
      leaseCheckpoint: features.LeaseCheckpoint,
      fastLeaseKeepAlive: features.FastLeaseKeepAlive,
      priorityRequest: features.PriorityRequest,
      txnModeWriteWithSharedBuffer: features.TxnModeWriteWithSharedBuffer,
      ...(options.leaseCheckpointIntervalMs === undefined ? {} : { leaseCheckpointIntervalMs: options.leaseCheckpointIntervalMs }),
      ...(options.authToken === undefined ? {} : { authToken: options.authToken }),
      ...(options.bcryptCost === undefined ? {} : { bcryptCost: options.bcryptCost }),
      ...(options.watchProgressNotifyIntervalMs === undefined ? {} : { watchProgressNotifyIntervalMs: options.watchProgressNotifyIntervalMs }),
    });
    this.compactor = compaction ? new AutoCompactor(compaction, () => this.raft.state.mvcc.revision, async (revision) => {
      const state = this.raft.state;
      if (revision <= state.mvcc.compactRevision) return;
      await this.raft.execute({ kind: "apply", entry: { command: { kind: "compact", revision: revision.toString() },
        ...(state.auth.enabled ? { identity: { name: "root", revision: state.auth.revision } } : {}) } });
    }) : undefined;
    try {
      const router = new RpcRouter(this.raft, features.StopGRPCServiceOnDefrag, options.enableGrpcGateway ?? true,
        options.warningUnaryRequestDurationMs, this.log, options.metrics === "extensive", this.tracing);
      const localAddress = features.SetMemberLocalAddr ? memberLocalAddress(options.initialAdvertisePeerUrls ??
        this.raft.configuration.members.find((member) => member.id === this.raft.id)?.peerUrls ?? []) : undefined;
      if (protocol === "etcd") {
        const peer = new EtcdPeerTransport(identity.clusterId, identity.memberId, peerListens[0]!, peerTls, undefined, options.peerClientTls,
          localAddress, { ...(options.raftReadTimeoutMs === undefined ? {} : { readMs: options.raftReadTimeoutMs }),
            ...(options.raftWriteTimeoutMs === undefined ? {} : { writeMs: options.raftWriteTimeoutMs }) }, this.log);
        peer.attach(this.raft);
        peer.onPromote(async (id, token) => { await router.unary("Cluster", "MemberPromote", { ID: id }, token ? { token } : {}); });
        transport = peer;
        this.peers = peerListens.map((url) => new EtcdPeerListener(peer, url, identity.clusterId, peerTls,
          options.socketReusePort, options.raftReadTimeoutMs, this.log));
      } else {
        const secret = options.peerSecret ?? this.raft.storageSecret;
        transport = new HttpPeerTransport(identity.clusterId, identity.memberId, secret, peerTls, undefined, options.peerClientTls, localAddress);
        this.peers = peerListens.map((url) => new PeerListener(this.raft, secret, url, peerTls, options.socketReusePort));
      }
      this.integrity = new IntegrityMonitor(this.raft, transport, features.InitialCorruptCheck, features.CompactHashCheck,
        options.corruptCheckIntervalMs ?? 0, options.compactHashCheckIntervalMs ?? 60_000, this.log);
      this.grpc = new GrpcServer(router, clientTls, options.grpcKeepAliveIntervalMs, options.grpcKeepAliveTimeoutMs,
        options.grpcMaxConcurrentStreams, options, this.readiness, options.socketReusePort, options.grpcKeepAliveMinTimeMs);
      this.gateways = [...clientHttpUrls, ...(options.listenGatewayUrl ? [options.listenGatewayUrl] : [])]
        .map((address) => new GatewayServer(address, router, clientTls, false, options, this.readiness, options.socketReusePort));
      this.gateways.push(...(options.listenMetricsUrls ?? []).map((address) =>
        new GatewayServer(address, router, clientTls, true, undefined, undefined, options.socketReusePort)));
      this.splitClientHttp = clientHttpUrls.length > 0;
      this.listenClients = clients.map(clientUrl);
      this.raft.onFatal(() => {
        this.closing = true;
        queueMicrotask(() => {
          void this.stopResources().catch((error: unknown) => {
            this.log("server.stop_failed", { error: error instanceof Error ? error.message : String(error) });
          });
        });
      });
    } catch (error) {
      this.raft.close();
      throw error;
    }
  }

  private readonly listenClients: string[];
  private readonly splitClientHttp: boolean;

  start(): Promise<void> {
    if (this.closing) return Promise.reject(new Error("Server is closed"));
    if (!this.startPromise) {
      this.startPromise = (async () => {
        try {
          await this.tracing.start();
          await this.integrity.checkInitial();
          for (const peer of this.peers) await peer.listen();
          await this.grpc.bind(this.listenClients, this.splitClientHttp);
          for (const gateway of this.gateways) await gateway.listen();
          if (this.profiling) { await acquireProfiler(); this.profilerAcquired = true; }
          this.raft.start();
          this.compactor?.start();
          this.integrity.start();
          this.log("server.started", { memberId: this.raft.id, clientUrls: this.clients,
            "snapshot-catchup-entries": this.snapshotCatchupEntries, "v2-deprecation": "write-only" });
          this.scheduleAnnouncement(0);
        } catch (error) {
          this.closing = true;
          await this.stopResources();
          throw error;
        }
      })();
    }
    return this.startPromise;
  }

  private scheduleAnnouncement(delay: number): void {
    if (this.closing) return;
    this.announceTimer = setTimeout(() => {
      void this.announce().catch(() => this.scheduleAnnouncement(1000));
    }, delay);
    this.announceTimer.unref();
  }

  private announce(): Promise<void> {
    if (this.closing) return Promise.reject(new Error("Server is closed"));
    if (this.published) return Promise.resolve();
    if (!this.announcing) {
      this.announcing = this.publishMember().then(() => { this.published = true; this.readiness.markReady(); })
        .finally(() => { this.announcing = undefined; });
    }
    return this.announcing;
  }

  private async publishMember(): Promise<void> {
    const member = this.raft.configuration.members.find((m) => m.id === this.raft.id);
    if (!member) throw new Error("Member has not joined the cluster");
    await this.raft.execute({ kind: "announce", member: { ...member, name: this.name, clientUrls: this.clients } });
  }

  async waitForReady(): Promise<void> {
    if (!this.startPromise || this.closing) throw new Error("Server is not running");
    await this.startPromise;
    await this.raft.linearizeLocal();
    await this.announce();
  }

  status(): ServerStatus {
    return { memberId: this.raft.id, clusterId: this.raft.clusterId, leaderId: this.raft.leaderId,
      role: this.raft.currentRole, term: this.raft.currentTerm, revision: this.raft.state.mvcc.revision.toString() };
  }

  private stopResources(): Promise<void> {
    if (!this.stopPromise) {
      this.readiness.close();
      if (this.announceTimer) clearTimeout(this.announceTimer);
      this.compactor?.stop();
      this.integrity.stop();
      this.stopPromise = (async () => {
        try { await Promise.all(this.gateways.map((gateway) => gateway.close())); }
        finally {
          try { await this.grpc.close(); }
          finally {
            try { await Promise.all(this.peers.map((peer) => peer.close())); }
            finally {
              try { this.raft.close(); }
              finally {
                try { await this.tracing.close(); }
                finally { if (this.profilerAcquired) { this.profilerAcquired = false; await releaseProfiler(); } }
              }
            }
          }
        }
      })();
    }
    return this.stopPromise;
  }

  close(): Promise<void> {
    if (!this.closePromise) {
      this.closing = true;
      this.closePromise = (async () => {
        await this.startPromise?.catch(() => {});
        await this.raft.transferLeadershipOnShutdown();
        await this.stopResources();
      })();
    }
    return this.closePromise;
  }
}

export function createEtcdServer(options: ServerOptions): EtcdServer { return new EtcdServer(options); }

export async function createJoiningEtcdServer(options: ServerOptions): Promise<EtcdServer> {
  if (!options.dataDir) throw new Error("A data directory is required");
  let configured = options;
  if (options.peerAutoTls && !options.peerTls) {
    const addresses = options.listenPeerUrls ?? [options.listenPeerUrl ?? "http://127.0.0.1:2380"];
    const years = options.selfSignedCertValidityYears === 0 ? 1 : options.selfSignedCertValidityYears ?? 1;
    const generated = selfSignedTls(options.dataDir, "peer", addresses, years);
    configured = { ...options, peerTls: { ...generated, ca: generated.cert, auto: true } };
  }
  const identity = await discoverIdentity(configured);
  return new EtcdServer({ ...configured, joining: true, identity });
}
