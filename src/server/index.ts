import { EtcdError, EtcdServerError, RpcCode } from "../core/errors.js";
import { Raft, type RaftOptions } from "../raft/node.js";
import { HttpPeerTransport, PeerListener, peerOrigin, peerSecure, peerUrl, type PeerTls } from "../raft/peer.js";
import { EtcdPeerListener, EtcdPeerTransport } from "../raft/etcd-peer.js";
import type { NodeIdentity, PeerTransport } from "../raft/types.js";
import { clientUrl, identityFor, listenUrl, type ClusterOptions } from "./config.js";
import { GrpcServer, type ClientTlsOptions } from "./grpc.js";
import { GatewayServer } from "./gateway.js";
import { RpcRouter } from "./rpc.js";
import type { ClientTls } from "../client/endpoint.js";
import { discoverIdentity } from "./discovery.js";
import { AutoCompactor, compactionSettings } from "./compactor.js";
import { selfSignedTls } from "./self-cert.js";
import { memberLocalAddress, resolveFeatures, type FeatureOverrides } from "./features.js";
import { IntegrityMonitor } from "./integrity.js";
import { unixAddress } from "../protocol/address.js";
import { validateCertificateRestrictions } from "../core/revocation.js";
import { storedWalIdentity } from "../storage/wal.js";
import { tlsPolicy } from "../core/tls-policy.js";
import type { AuthTokenOptions } from "../core/tokens.js";
import type { GatewayAccessOptions } from "./gateway.js";
import { join } from "node:path";
import { acquireProfiler, releaseProfiler } from "./profiling.js";
import { ClientReadiness } from "./readiness.js";
import { ServerTracing, type DistributedTracingOptions } from "./tracing.js";

export type { ClientTlsOptions } from "./grpc.js";
export type { PeerTls } from "../raft/peer.js";
export { EtcdServerError } from "../core/errors.js";
export type { EtcdServerErrorCode } from "../core/errors.js";
export { restoreSnapshot } from "./restore.js";
export { resolveBootstrap } from "./bootstrap.js";
export type { DiscoveryOptions } from "./bootstrap.js";
export type { RestoreOptions } from "./restore.js";
export type { AuthTokenOptions, JwtSignMethod } from "../core/tokens.js";
export type { FeatureGates, FeatureOverrides } from "./features.js";
export type { DistributedTracingOptions } from "./tracing.js";
export type { ClusterOptions } from "./config.js";
export type { GatewayAccessOptions } from "./gateway.js";
export type { NodeIdentity } from "../raft/types.js";
export type { CertificateRestrictions } from "../core/revocation.js";
export type { TlsPolicy } from "../core/tls-policy.js";

/** Options of a member. Only `dataDir` is required. Times are milliseconds. */
export interface ServerOptions extends ClusterOptions, GatewayAccessOptions {
  /** The folder for the data of this member. Every member needs its own, and it is created when missing. */
  dataDir: string;
  /** A separate folder for the write-ahead log, such as one on a faster disk. Default: `member/wal` in `dataDir`. */
  walDir?: string | undefined;
  /** Where clients connect. Port 0 picks a free port, see `server.clientUrls`. Default: `http://127.0.0.1:2379`. */
  listenClientUrls?: readonly string[] | undefined;
  /** Separate addresses for HTTP. `listenClientUrls` then only serves gRPC. */
  listenClientHttpUrls?: readonly string[] | undefined;
  /** Additional addresses that only serve metrics and health. */
  listenMetricsUrls?: readonly string[] | undefined;
  /** The client addresses that the cluster hands out. Default: the addresses that the member listens on. */
  advertiseClientUrls?: readonly string[] | undefined;
  /** An additional address for the JSON gateway. */
  listenGatewayUrl?: string | undefined;
  /** Serves the JSON gateway next to gRPC. Default: `true`. */
  enableGrpcGateway?: boolean | undefined;
  /** Whether the member joins an existing cluster. `createJoiningEtcdServer` sets it. */
  joining?: boolean | undefined;
  /** Turns this member and its data into a new cluster of one, after the majority of the old one was lost. Default: `false`. */
  forceNewCluster?: boolean | undefined;
  /** The IDs of the cluster and the member. By default they follow from `initialCluster` and `clusterToken`. */
  identity?: NodeIdentity | undefined;
  /** A shared secret of at least 32 bytes that the members of a `native` cluster need. */
  peerSecret?: Buffer | undefined;
  /** How members talk to each other. `etcd` also works with upstream members. Default: `etcd`. */
  peerProtocol?: "etcd" | "native" | undefined;
  /** The certificate for `https` client addresses. */
  clientTls?: ClientTlsOptions | undefined;
  /** The certificate for `https` peer addresses. */
  peerTls?: PeerTls | undefined;
  /** A different certificate for the connections to other members. Default: `peerTls`. */
  peerClientTls?: ClientTls | undefined;
  /** The host name to expect in the certificates of other members, in place of their address. */
  peerServerName?: string | undefined;
  /** Creates a self-signed certificate for clients when `clientTls` is missing. Default: `false`. */
  autoTls?: boolean | undefined;
  /** Creates a self-signed certificate for members when `peerTls` is missing. It encrypts, but does not authenticate. Default: `false`. */
  peerAutoTls?: boolean | undefined;
  /** How long created certificates are valid. Default: 1. */
  selfSignedCertValidityYears?: number | undefined;
  /** How often the leader reports to the other members. Default: 100. */
  heartbeatMs?: number | undefined;
  /** Asks the others before an election starts, so that a reconnecting member does not disturb the leader. Default: `true`. */
  preVote?: boolean | undefined;
  /** Shortens the first election after a start. Default: `true`. */
  initialElectionTickAdvance?: boolean | undefined;
  /** How often a version downgrade is checked. Default: 5000. */
  downgradeCheckTimeMs?: number | undefined;
  /** The shortest time without a heartbeat after which a member asks for an election. At least three heartbeats. Default: 1000. */
  electionMinMs?: number | undefined;
  /** The longest time without a heartbeat after which a member asks for an election. Default: twice `electionMinMs`. */
  electionMaxMs?: number | undefined;
  /** Entries of the log between two snapshots. Default: 10000. */
  snapshotCount?: number | undefined;
  /** Entries of the log to keep for members that lag behind. Default: 5000. */
  snapshotCatchupEntries?: number | undefined;
  /** The longest time until changes are written to the database file. Default: 100. */
  backendBatchIntervalMs?: number | undefined;
  /** The number of changes after which the database file is written. Default: 10000. */
  backendBatchLimit?: number | undefined;
  /** Does not wait for the disk. A crash can lose data, so use it for tests only. Default: `false`. */
  unsafeNoFsync?: boolean | undefined;
  /** Keeps the database file in memory when the system permits it. Default: `false`. */
  memoryMlock?: boolean | undefined;
  /** How free pages of the database file are stored. Default: `map`. */
  freelistType?: "array" | "map" | undefined;
  /** Defragments the database at the start when this much space is free. Default: 0, which is never. */
  bootstrapDefragThresholdMegabytes?: number | undefined;
  /** Revisions that a compaction removes at once. Default: 1000. */
  compactionBatchLimit?: number | undefined;
  /** The pause between two batches of a compaction. Default: 10. */
  compactionSleepIntervalMs?: number | undefined;
  /** Logs a warning when applying an entry takes longer. Default: 100. */
  warningApplyDurationMs?: number | undefined;
  /** Logs a warning when a request takes longer. Default: 300. */
  warningUnaryRequestDurationMs?: number | undefined;
  /** `extensive` adds the duration of gRPC calls to the metrics. Default: `basic`. */
  metrics?: "basic" | "extensive" | undefined;
  /** Sends traces to an OpenTelemetry collector. */
  tracing?: DistributedTracingOptions | undefined;
  /** Lets several processes listen on the same port. Default: `false`. */
  socketReusePort?: boolean | undefined;
  /** Accepted for configurations of etcd. Node.js always reuses addresses, so it changes nothing. */
  socketReuseAddress?: boolean | undefined;
  /** The longest silence of a connection to another member. At least 5000, which is the default. */
  raftReadTimeoutMs?: number | undefined;
  /** The longest time to send a message to another member. At least 5000, which is the default. */
  raftWriteTimeoutMs?: number | undefined;
  /** The longest time for the cluster to agree on a change. Requests fail with `DEADLINE_EXCEEDED` afterwards, or with `UNAVAILABLE` while there is no leader. Default: 5000. */
  requestTimeoutMs?: number | undefined;
  /** How often the server pings idle clients. By default it does not. */
  grpcKeepAliveIntervalMs?: number | undefined;
  /** How long the server waits for the answer to a ping. Default: 20000. */
  grpcKeepAliveTimeoutMs?: number | undefined;
  /** The shortest time between pings of a client. Clients that ping more often are disconnected. Default: 5000. */
  grpcKeepAliveMinTimeMs?: number | undefined;
  /** The most calls at the same time on one connection. By default there is no limit. */
  grpcMaxConcurrentStreams?: number | undefined;
  /** The oldest TLS version for clients and members. Default: `TLS1.2`. */
  tlsMinVersion?: "TLS1.2" | "TLS1.3" | undefined;
  /** The newest TLS version for clients and members. Default: `TLS1.3`. */
  tlsMaxVersion?: "TLS1.2" | "TLS1.3" | undefined;
  /** The allowed cipher suites for TLS 1.2, with the names that etcd uses. */
  cipherSuites?: readonly string[] | undefined;
  /** The largest request. Default: 1572864, which is 1.5 MiB. */
  maxRequestBytes?: number | undefined;
  /** The most operations in a transaction. Default: 128. */
  maxTxnOps?: number | undefined;
  /** Snapshot files to keep. 0 keeps all. Default: 5. */
  maxSnapshots?: number | undefined;
  /** Files of the write-ahead log to keep. 0 keeps all. Default: 5. */
  maxWals?: number | undefined;
  /** The most learners in the cluster. Use the same number on every member. Default: 1. */
  maxLearners?: number | undefined;
  /** Refuses membership changes that would endanger the majority. Default: `true`. */
  strictReconfigCheck?: boolean | undefined;
  /** The size of the database at which writes are refused. A negative number turns the limit off. Default: 2 GiB. */
  quotaBackendBytes?: number | undefined;
  /** Saves the remaining time of long leases, so that a new leader does not start them again. Default: `false`. */
  leaseCheckpoint?: boolean | undefined;
  /** How often the remaining time of leases is saved. Default: 300000. */
  leaseCheckpointIntervalMs?: number | undefined;
  /** Turns features of etcd 3.7 on or off, such as `InitialCorruptCheck`. */
  featureGates?: FeatureOverrides | undefined;
  /** How often the data of the members is compared. Default: 0, which is never. */
  corruptCheckIntervalMs?: number | undefined;
  /** How often compacted data is compared, when `CompactHashCheck` is on. Default: 60000. */
  compactHashCheckIntervalMs?: number | undefined;
  /** The kind of tokens for signed-in users. Default: `{ type: "simple" }`, with tokens for 300 seconds. */
  authToken?: AuthTokenOptions | undefined;
  /** The cost of hashing passwords, from 4 to 31. Default: 10. */
  bcryptCost?: number | undefined;
  /** Whether `autoCompactionRetention` is a time or a number of revisions. Default: `periodic`. */
  autoCompactionMode?: "periodic" | "revision" | undefined;
  /** The history to keep, such as `1h` for `periodic` or `1000` for `revision`. A plain number means hours in `periodic` mode. Default: `0`, which never compacts. */
  autoCompactionRetention?: string | undefined;
  /** How often idle watches with `progress` get an empty response. Default: 600000. */
  watchProgressNotifyIntervalMs?: number | undefined;
  /** Receives events such as `server.started`. By default nothing is logged. */
  log?: ((event: string, fields: Record<string, unknown>) => void) | undefined;
}

/** The state of a member, as `server.status()` returns it. */
export interface ServerStatus {
  /** The ID of this member. */
  memberId: string;
  /** The ID of the cluster. */
  clusterId: string;
  /** The ID of the leader, or `null` while there is none. */
  leaderId: string | null;
  /** The role of this member. */
  role: "follower" | "candidate" | "leader";
  /** The number of the current election term. */
  term: number;
  /** The latest revision that this member has applied. */
  revision: string;
}

/** Opens the data directory. Unusable data gets a code, while errors of the file system keep their own. */
function openRaft(options: RaftOptions): Raft {
  try { return new Raft(options); }
  catch (cause) {
    if (!(cause instanceof Error) || "code" in cause) throw cause;
    throw new EtcdServerError("INVALID_DATA_DIR", `The data in ${options.directory} cannot be used: ${cause.message}`, { cause });
  }
}

/**
 * A member of an etcd cluster that runs in this process.
 * ```ts
 * const server = createEtcdServer({ dataDir: "./data/default" });
 * await server.start();
 * await server.waitForReady();
 * // ...
 * await server.close();
 * ```
 */
export class EtcdServer {
  private readonly readiness = new ClientReadiness();
  private readonly raft: Raft;
  private readonly peers: Array<PeerListener | EtcdPeerListener>;
  private readonly grpc: GrpcServer;
  private readonly gateways: GatewayServer[];
  private readonly compactor: AutoCompactor | undefined;
  private readonly integrity: IntegrityMonitor;
  private clients: string[];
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
    if (!options.dataDir) throw new EtcdServerError("INVALID_OPTIONS", "A data directory is required");
    this.profiling = options.enablePprof ?? false;
    this.tracing = new ServerTracing(options.tracing);
    const features = resolveFeatures({ ...(options.leaseCheckpoint === undefined ? {} : { LeaseCheckpoint: options.leaseCheckpoint }),
      ...options.featureGates });
    const compaction = compactionSettings(options.autoCompactionMode ?? "periodic", options.autoCompactionRetention ?? "0");
    this.name = options.name ?? "default";
    if (options.listenPeerUrl && options.listenPeerUrls) throw new EtcdServerError("INVALID_OPTIONS", "Choose one peer listener option");
    const peerListens = (options.listenPeerUrls ?? [options.listenPeerUrl ?? "http://127.0.0.1:2380"]).map(peerUrl);
    if (!peerListens.length || new Set(peerListens.map(peerOrigin)).size !== peerListens.length) {
      throw new EtcdServerError("INVALID_OPTIONS", "Peer listen URLs must be nonempty and unique");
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
    if (!clients.length) throw new EtcdServerError("INVALID_OPTIONS", "At least one client URL is required");
    const clientHttpUrls = options.listenClientHttpUrls ?? [];
    const listenKey = (address: string): string => {
      const unix = unixAddress(address);
      return unix ? "unix:" + unix.path : clientUrl(address);
    };
    const clientKeys = [...clients, ...clientHttpUrls].map(listenKey);
    if (new Set(clientKeys).size !== clientKeys.length) throw new EtcdServerError("INVALID_OPTIONS", "Client listen URLs must be unique");
    const years = options.selfSignedCertValidityYears === 0 ? 1 : options.selfSignedCertValidityYears ?? 1;
    const policy = tlsPolicy(options.tlsMinVersion, options.tlsMaxVersion, options.cipherSuites);
    const configuredClientTls: ClientTlsOptions | undefined = options.clientTls ??
      (options.autoTls ? selfSignedTls(options.dataDir, "client", [...clients, ...clientHttpUrls, ...(options.listenMetricsUrls ?? [])], years) : undefined);
    const clientTls = configuredClientTls ? { ...configuredClientTls, ...policy,
      certificateAuth: configuredClientTls.certificateAuth ?? configuredClientTls.requireClientCertificate ?? false,
      requireClientCertificate: Boolean(configuredClientTls.ca || configuredClientTls.requireClientCertificate || configuredClientTls.certificateAuth) } : undefined;
    if (!clientTls && (options.listenMetricsUrls ?? []).some((address) =>
      unixAddress(address)?.secure ?? listenUrl(address, "metrics").startsWith("https:"))) throw new EtcdServerError("INVALID_OPTIONS", "client TLS key/cert (--cert-file, --key-file) must be provided for metrics secure url");
    const generatedPeer = !options.peerTls && options.peerAutoTls
      ? selfSignedTls(options.dataDir, "peer", peerListens.map((url) => url.toString()), years) : undefined;
    const peerCredentials = options.peerTls ?? (generatedPeer ? { ...generatedPeer, ca: generatedPeer.cert, auto: true } : undefined);
    const configuredPeer = peerCredentials && Object.keys(policy).length ? { ...peerCredentials, ...policy } : peerCredentials;
    const peerTls: PeerTls | undefined = configuredPeer && options.peerServerName
      ? { ...configuredPeer, serverName: options.peerServerName } : configuredPeer;
    validateCertificateRestrictions(clientTls);
    validateCertificateRestrictions(peerTls);
    if (peerListens.some(peerSecure) && !peerTls) throw new EtcdServerError("INVALID_OPTIONS", "Peer TLS credentials are required");
    this.clients = [...(options.advertiseClientUrls ?? clients)].map(clientUrl);
    if (!this.clients.length) throw new EtcdServerError("INVALID_OPTIONS", "At least one advertised client URL is required");
    const protocol = options.peerProtocol ?? "etcd";
    if (protocol !== "etcd" && protocol !== "native") throw new EtcdServerError("INVALID_OPTIONS", "Invalid peer protocol");
    if (protocol === "native" && (identity.genesis.members.length > 1 || options.joining) && !options.peerSecret) {
      throw new EtcdServerError("INVALID_OPTIONS", "A shared peer secret is required for a cluster");
    }
    if (options.peerSecret && options.peerSecret.length < 32) throw new EtcdServerError("INVALID_OPTIONS", "Peer secret must contain at least 32 bytes");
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
    this.raft = openRaft({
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
      this.advertised = options.advertiseClientUrls !== undefined;
    } catch (error) {
      void this.raft.close();
      throw error;
    }
  }

  private listenClients: string[];
  private readonly advertised: boolean;
  private readonly splitClientHttp: boolean;

  /** The addresses clients connect to. A listen URL with port 0 shows the port the system chose once `start()` resolves. */
  get clientUrls(): readonly string[] { return this.listenClients; }

  /** Opens the listeners and joins the cluster. It resolves once the ports are open, and `waitForReady()` tells when requests can succeed. */
  start(): Promise<void> {
    if (this.closing) return Promise.reject(new EtcdServerError("SERVER_CLOSED", "Server is closed"));
    if (!this.startPromise) {
      this.startPromise = (async () => {
        try {
          await this.tracing.start();
          await this.integrity.checkInitial();
          for (const peer of this.peers) await peer.listen();
          this.listenClients = await this.grpc.bind(this.listenClients, this.splitClientHttp);
          if (!this.advertised) this.clients = this.listenClients;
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
    if (this.closing) return Promise.reject(new EtcdServerError("SERVER_CLOSED", "Server is closed"));
    if (this.published) return Promise.resolve();
    if (!this.announcing) {
      this.announcing = this.publishMember().then(() => { this.published = true; this.readiness.markReady(); })
        .finally(() => { this.announcing = undefined; });
    }
    return this.announcing;
  }

  private async publishMember(): Promise<void> {
    const member = this.raft.configuration.members.find((m) => m.id === this.raft.id);
    if (!member) throw new EtcdError(RpcCode.Unavailable, "Member has not joined the cluster");
    await this.raft.execute({ kind: "announce", member: { ...member, name: this.name, clientUrls: this.clients } });
  }

  /** Waits until the cluster has a leader and this member can answer. Rejects with `UNAVAILABLE` when there is no leader within `requestTimeoutMs`, so call it again while other members start. */
  async waitForReady(): Promise<void> {
    if (!this.startPromise || this.closing) throw new EtcdServerError("SERVER_CLOSED", "Server is not running");
    await this.startPromise;
    await this.raft.linearizeLocal();
    await this.announce();
  }

  /** Reads the state of this member without contacting others. */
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
              try { await this.raft.close(); }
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

  /** Hands over the leadership, closes the listeners, and saves the data. A closed member cannot start again: create a new one with the same `dataDir`. */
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

  /** Closes the member at the end of an `await using` block. */
  [Symbol.asyncDispose](): Promise<void> { return this.close(); }
}

/** Creates a member of a new or an existing cluster and opens its data directory. Call `start()` next. */
export function createEtcdServer(options: ServerOptions): EtcdServer { return new EtcdServer(options); }

/** Creates a member that joins a running cluster for the first time. Add it with `client.cluster.add()` before, and list all members in `initialCluster`. */
export async function createJoiningEtcdServer(options: ServerOptions): Promise<EtcdServer> {
  if (!options.dataDir) throw new EtcdServerError("INVALID_OPTIONS", "A data directory is required");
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
