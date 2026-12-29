import { readFile } from "node:fs/promises";
import { createInterface } from "node:readline/promises";
import { Writable } from "node:stream";
import { setTimeout as delay } from "node:timers/promises";
import { parseArgs } from "node:util";
import { createEtcdServer, createJoiningEtcdServer, restoreSnapshot, type AuthTokenOptions, type JwtSignMethod, type ClientTlsOptions, type PeerTls, type ServerOptions } from "./index.js";
import { featureGates } from "./features.js";
import { revokedSerials } from "../core/revocation.js";
import { booleanValue, configFileArguments, environmentArguments, type OptionTypes } from "./config-file.js";
import { resolveBootstrap, type DiscoveryOptions } from "./bootstrap.js";
import { serverLogger } from "./logging.js";

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName = invokedName === "etcd-ts" || invokedName === "etcd-typescript"
  ? invokedName
  : "etcd";

const help = `Usage: ${cliName} [serve|restore] [options]\n\n` +
  "  --config-file PATH               Read server settings from YAML\n" +
  "  --name NAME                     Member name (default: default)\n" +
  "  --data-dir PATH                 Member data directory\n" +
  "  --wal-dir PATH                  Dedicated WAL directory\n" +
  "  --listen-client-urls URLS       gRPC listen URLs, comma separated\n" +
  "  --listen-client-http-urls URLS  Separate HTTP listen URLs\n" +
  "  --listen-metrics-urls URLS      Separate metrics and health listeners\n" +
  "  --advertise-client-urls URLS    Client URLs reported to the cluster\n" +
  "  --listen-gateway-url URL        Optional JSON gateway listener\n" +
  "  --enable-grpc-gateway BOOL       Enable the JSON gateway\n" +
  "  --enable-pprof                   Enable runtime profiling endpoints\n" +
  "  --listen-peer-urls URLS         Peer listen URLs, comma separated\n" +
  "  --socket-reuse-port BOOL --socket-reuse-address BOOL\n" +
  "  --initial-advertise-peer-urls URLS  Peer URLs for this member\n" +
  "  --initial-cluster MEMBERS       Comma separated name=URL pairs\n" +
  "  --initial-cluster-token TOKEN   Cluster identity token\n" +
  "  --initial-cluster-state STATE   new or existing\n" +
  "  --force-new-cluster BOOL        Recover as a single member\n" +
  "  --discovery-srv DOMAIN          Discover peers through DNS SRV records\n" +
  "  --discovery-srv-name NAME       DNS SRV service suffix\n" +
  "  --discovery-endpoints URLS       Endpoints of the discovery cluster\n" +
  "  --discovery-token TOKEN          Discovery registry token\n" +
  "  --discovery-cert PATH --discovery-key PATH --discovery-cacert PATH\n" +
  "  --discovery-user NAME --discovery-password PASSWORD\n" +
  "  --discovery-insecure-transport BOOL --discovery-insecure-skip-tls-verify BOOL\n" +
  "  --discovery-dial-timeout DURATION --discovery-request-timeout DURATION\n" +
  "  --discovery-keepalive-time DURATION --discovery-keepalive-timeout DURATION\n" +
  "  --peer-secret-file PATH         Shared peer secret (at least 32 bytes)\n" +
  "  --cert-file PATH --key-file PATH [--trusted-ca-file PATH] [--client-cert-auth]\n" +
  "  --client-cert-file PATH --client-key-file PATH\n" +
  "  --client-crl-file PATH            Client certificate revocation list\n" +
  "  --client-cert-allowed-cn NAMES    Allowed client certificate common names\n" +
  "  --client-cert-allowed-hostname NAMES  Allowed client certificate hostnames\n" +
  "  --auto-tls --peer-auto-tls         Generate TLS certificates\n" +
  "  --self-signed-cert-validity N    Certificate validity in years\n" +
  "  --peer-cert-file PATH --peer-key-file PATH [--peer-trusted-ca-file PATH]\n" +
  "  --peer-client-cert-auth            Authenticate peer client certificates\n" +
  "  --peer-crl-file PATH              Peer certificate revocation list\n" +
  "  --peer-cert-allowed-cn NAMES      Allowed peer certificate common names\n" +
  "  --peer-cert-allowed-hostname NAMES  Allowed peer certificate hostnames\n" +
  "  --peer-skip-client-san-verification  Skip peer address SAN matching\n" +
  "  --peer-client-cert-file PATH --peer-client-key-file PATH\n" +
  "  --auth-token TYPE[,OPTIONS]     simple, jwt, or an empty value\n" +
  "  --auth-token-ttl SECONDS         Simple token lifetime\n" +
  "  --bcrypt-cost N                 Password hashing cost\n" +
  "  --heartbeat-interval N           Heartbeat interval in milliseconds\n" +
  "  --raft-read-timeout DURATION --raft-write-timeout DURATION\n" +
  "  --pre-vote BOOL                  Enable Raft pre-voting\n" +
  "  --initial-election-tick-advance BOOL\n" +
  "  --downgrade-check-time DURATION\n" +
  "  --election-timeout N             Election timeout in milliseconds\n" +
  "  --snapshot-count N              Raft entries between snapshots\n" +
  "  --snapshot-catchup-entries N     Raft entries retained for lagging peers\n" +
  "  --backend-batch-interval DURATION  Maximum backend flush interval\n" +
  "  --backend-batch-limit N           Backend operations between flushes\n" +
  "  --backend-bbolt-freelist-type TYPE  array or map\n" +
  "  --bootstrap-defrag-threshold-megabytes N  Defragment on startup\n" +
  "  --memory-mlock BOOL --unsafe-no-fsync BOOL\n" +
  "  --max-request-bytes N            Maximum encoded write request size\n" +
  "  --max-txn-ops N                  Maximum operations per transaction\n" +
  "  --max-snapshots N               Snapshot files to retain, 0 for all\n" +
  "  --max-wals N                    WAL files to retain, 0 for all\n" +
  "  --max-learners N                Maximum learner members\n" +
  "  --strict-reconfig-check BOOL    Check quorum health before membership changes\n" +
  "  --quota-backend-bytes N         Backend quota in bytes\n" +
  "  --auto-compaction-mode MODE     periodic or revision\n" +
  "  --auto-compaction-retention N   Duration or revision count\n" +
  "  --compaction-batch-limit N --compaction-sleep-interval DURATION\n" +
  "  --feature-gates GATES           Server feature gate settings\n" +
  "  --corrupt-check-time DURATION   Periodic corruption check interval\n" +
  "  --compact-hash-check-time DURATION  Compaction hash check interval\n" +
  "  --watch-progress-notify-interval DURATION\n" +
  "  --grpc-keepalive-interval DURATION --grpc-keepalive-timeout DURATION\n" +
  "  --grpc-keepalive-min-time DURATION\n" +
  "  --warning-apply-duration DURATION --warning-unary-request-duration DURATION\n" +
  "  --max-concurrent-streams N       Maximum streams per gRPC connection\n" +
  "  --tls-min-version VERSION --tls-max-version VERSION --cipher-suites NAMES\n" +
  "  --cors ORIGINS --host-whitelist HOSTS\n" +
  "  --logger zap --log-level LEVEL --log-format FORMAT --log-outputs TARGETS\n" +
  "  --enable-log-rotation BOOL --log-rotation-config-json JSON\n" +
  "  --metrics basic|extensive\n" +
  "  --enable-distributed-tracing BOOL\n" +
  "  --distributed-tracing-address HOST:PORT --distributed-tracing-service-name NAME\n" +
  "  --distributed-tracing-instance-id ID --distributed-tracing-sampling-rate N\n" +
  "  --snapshot PATH                 Snapshot file for restore\n" +
  "  --bump-revision N               Revision increase for restore\n" +
  "  --mark-compacted                Mark the restored revision compacted\n" +
  "  --debug                         Log state changes\n" +
  "  --version                       Print etcd compatibility version\n" +
  "  -h, --help                      Show this help\n\n" +
  `Example:\n  ${cliName} serve --data-dir ./etcd-data\n`;

function list(value: string): string[] {
  const result = value.split(",").map((part) => part.trim());
  if (result.some((part) => !part)) throw new Error("URL lists cannot contain empty entries");
  return result;
}

function cluster(value: string): Record<string, string[]> {
  const result: Record<string, string[]> = Object.create(null) as Record<string, string[]>;
  for (const pair of list(value)) {
    const separator = pair.indexOf("=");
    if (separator < 1) throw new Error("Initial cluster entries must use name=URL");
    const name = pair.slice(0, separator), url = pair.slice(separator + 1);
    if (!url) throw new Error("An initial cluster URL is required");
    (result[name] ??= []).push(url);
  }
  return result;
}

function durationMs(value: string, precise = false): number {
  if (value === "0") return 0;
  const sign = value.startsWith("-") ? -1 : 1;
  const units: Record<string, number> = { ns: 0.000001, us: 0.001, "µs": 0.001, "μs": 0.001, ms: 1, s: 1000, m: 60_000, h: 3_600_000 };
  const part = /(?:\d+(?:\.\d*)?|\.\d+)(ns|us|µs|μs|ms|s|m|h)/gy;
  let total = 0, offset = /^[+-]/.test(value) ? 1 : 0;
  while (offset < value.length) {
    part.lastIndex = offset;
    const match = part.exec(value);
    if (!match) throw new Error("Invalid duration");
    const unit = match[1]!;
    total += Number(match[0].slice(0, -unit.length)) * units[unit]!;
    offset = part.lastIndex;
  }
  if (!total && offset <= 1 && /^[+-]?$/.test(value) || !Number.isFinite(total)) throw new Error("Invalid duration");
  return sign * (precise ? total : Math.ceil(total));
}

async function discoveryOptions(values: ReturnType<typeof parseOptions>["values"]): Promise<DiscoveryOptions> {
  const [cert, key, ca] = await Promise.all([
    values["discovery-cert"] ? readFile(values["discovery-cert"]) : undefined,
    values["discovery-key"] ? readFile(values["discovery-key"]) : undefined,
    values["discovery-cacert"] ? readFile(values["discovery-cacert"]) : undefined,
  ]);
  if (Boolean(cert) !== Boolean(key)) throw new Error("Both discovery certificate and key are required");
  const user = values["discovery-user"]?.split(":");
  if (user && user.length > 1 && values["discovery-password"] !== undefined) throw new Error("Discovery password was supplied twice");
  const username = user?.[0];
  let password = values["discovery-password"] ?? (user && user.length > 1 ? user.slice(1).join(":") : undefined);
  if (username && password === undefined) {
    if (!process.stdin.isTTY) throw new Error("A discovery password is required");
    const sink = new Writable({ write: (_chunk, _encoding, done) => done() });
    const input = createInterface({ input: process.stdin, output: sink, terminal: true });
    process.stderr.write("Discovery password: ");
    try { password = await input.question(""); }
    finally { input.close(); process.stderr.write("\n"); }
  }
  if (password !== undefined && !username) throw new Error("A discovery username is required");
  const durations = {
    "discovery-dial-timeout": "dialTimeoutMs", "discovery-request-timeout": "requestTimeoutMs",
    "discovery-keepalive-time": "keepAliveMs", "discovery-keepalive-timeout": "keepAliveTimeoutMs",
  } as const;
  const result: DiscoveryOptions = {
    ...(values["discovery-endpoints"] ? { endpoints: list(values["discovery-endpoints"]) } : {}),
    ...(values["discovery-token"] ? { token: values["discovery-token"] } : {}),
    ...(values["discovery-srv"] ? { srv: values["discovery-srv"] } : {}),
    ...(values["discovery-srv-name"] ? { srvName: values["discovery-srv-name"] } : {}),
    ...(username ? { username, ...(password === undefined ? {} : { password }) } : {}),
    ...(cert || ca ? { tls: { ...(cert ? { certificateChain: cert } : {}), ...(key ? { privateKey: key } : {}),
      ...(ca ? { rootCertificates: ca } : {}) } } : {}),
    ...(values["discovery-insecure-transport"] === undefined ? {} : { insecureTransport: values["discovery-insecure-transport"] }),
    ...(values["discovery-insecure-skip-tls-verify"] === undefined ? {} : { insecureSkipTlsVerify: values["discovery-insecure-skip-tls-verify"] }),
  };
  for (const [flag, field] of Object.entries(durations)) {
    const value = values[flag as keyof typeof durations];
    if (value !== undefined) result[field] = durationMs(value) || 2_147_483_647;
  }
  return result;
}

async function authTokenOptions(value: string | undefined, ttl: string | undefined): Promise<AuthTokenOptions | undefined> {
  if (value === undefined && ttl === undefined) return undefined;
  const [type = "", ...entries] = (value ?? "simple").split(",");
  const fields = new Map<string, string>();
  for (const entry of entries) {
    const parts = entry.split("=");
    if (parts.length !== 2 || !parts[0] || fields.has(parts[0])) throw new Error("Invalid auth token options");
    fields.set(parts[0], parts[1]!);
  }
  if (type === "") return { type: "none" };
  if (type === "simple") {
    const seconds = ttl === undefined ? 300 : Number(ttl);
    if (ttl !== undefined && !/^\d+$/.test(ttl) || !Number.isSafeInteger(seconds)) throw new Error("Invalid auth token TTL");
    return { type, ttlSeconds: seconds };
  }
  if (type !== "jwt") throw new Error("Invalid auth token type");
  const method = fields.get("sign-method");
  if (!method) throw new Error("JWT signing method is required");
  const [privateKey, publicKey] = await Promise.all([
    fields.get("priv-key") ? readFile(fields.get("priv-key")!) : Promise.resolve(undefined),
    fields.get("pub-key") ? readFile(fields.get("pub-key")!) : Promise.resolve(undefined),
  ]);
  return { type, signMethod: method as JwtSignMethod,
    ...(privateKey ? { privateKey } : {}), ...(publicKey ? { publicKey } : {}),
    ...(fields.get("ttl") ? { ttlMs: durationMs(fields.get("ttl")!) } : {}) };
}

async function credentials(cert: string | undefined, key: string | undefined,
  ca: string | undefined): Promise<{ cert: Buffer; key: Buffer; ca?: Buffer } | undefined> {
  if (!cert && !key && !ca) return undefined;
  if (!cert || !key) throw new Error("Both certificate and key files are required");
  const [certificate, privateKey, root] = await Promise.all([
    readFile(cert), readFile(key), ca ? readFile(ca) : Promise.resolve(undefined),
  ]);
  return { cert: certificate, key: privateKey, ...(root ? { ca: root } : {}) };
}

const cliOptions = {
    "config-file": { type: "string" },
    name: { type: "string", default: "default" },
    "data-dir": { type: "string" },
    "wal-dir": { type: "string" },
    "listen-client-urls": { type: "string", default: "http://127.0.0.1:2379" },
    "listen-client-http-urls": { type: "string" },
    "listen-metrics-urls": { type: "string" },
    "advertise-client-urls": { type: "string" },
    "listen-gateway-url": { type: "string" },
    "enable-grpc-gateway": { type: "boolean" },
    "enable-pprof": { type: "boolean" },
    "listen-peer-urls": { type: "string", default: "http://127.0.0.1:2380" },
    "socket-reuse-port": { type: "boolean" }, "socket-reuse-address": { type: "boolean" },
    "initial-advertise-peer-urls": { type: "string" },
    "initial-cluster": { type: "string" },
    "initial-cluster-token": { type: "string", default: "etcd-cluster" },
    "initial-cluster-state": { type: "string", default: "new" },
    "force-new-cluster": { type: "boolean" },
    "discovery-srv": { type: "string" }, "discovery-srv-name": { type: "string" },
    "discovery-endpoints": { type: "string" }, "discovery-token": { type: "string" },
    "discovery-cert": { type: "string" }, "discovery-key": { type: "string" }, "discovery-cacert": { type: "string" },
    "discovery-user": { type: "string" }, "discovery-password": { type: "string" },
    "discovery-insecure-transport": { type: "boolean" }, "discovery-insecure-skip-tls-verify": { type: "boolean" },
    "discovery-dial-timeout": { type: "string" }, "discovery-request-timeout": { type: "string" },
    "discovery-keepalive-time": { type: "string" }, "discovery-keepalive-timeout": { type: "string" },
    "discovery-fallback": { type: "string" }, "v2-deprecation": { type: "string" },
    "peer-secret-file": { type: "string" },
    "cert-file": { type: "string" }, "key-file": { type: "string" },
    "client-cert-file": { type: "string" }, "client-key-file": { type: "string" },
    "auto-tls": { type: "boolean" }, "peer-auto-tls": { type: "boolean" }, "self-signed-cert-validity": { type: "string" },
    "trusted-ca-file": { type: "string" }, "client-cert-auth": { type: "boolean" }, "client-crl-file": { type: "string" },
    "client-cert-allowed-cn": { type: "string" }, "client-cert-allowed-hostname": { type: "string" },
    "peer-cert-file": { type: "string" }, "peer-key-file": { type: "string" }, "peer-client-cert-auth": { type: "boolean" },
    "peer-client-cert-file": { type: "string" }, "peer-client-key-file": { type: "string" },
    "auth-token": { type: "string" }, "auth-token-ttl": { type: "string" }, "bcrypt-cost": { type: "string" },
    "heartbeat-interval": { type: "string" }, "election-timeout": { type: "string" }, "pre-vote": { type: "boolean" },
    "initial-election-tick-advance": { type: "boolean" }, "downgrade-check-time": { type: "string" },
    "raft-read-timeout": { type: "string" }, "raft-write-timeout": { type: "string" },
    "peer-trusted-ca-file": { type: "string" }, "peer-crl-file": { type: "string" }, "snapshot-count": { type: "string" },
    "snapshot-catchup-entries": { type: "string" },
    "peer-cert-allowed-cn": { type: "string" }, "peer-cert-allowed-hostname": { type: "string" },
    "peer-skip-client-san-verification": { type: "boolean" },
    "backend-batch-interval": { type: "string" }, "backend-batch-limit": { type: "string" },
    "backend-bbolt-freelist-type": { type: "string" }, "bootstrap-defrag-threshold-megabytes": { type: "string" },
    "memory-mlock": { type: "boolean" }, "unsafe-no-fsync": { type: "boolean" },
    "max-request-bytes": { type: "string" }, "max-txn-ops": { type: "string" },
    "max-snapshots": { type: "string" }, "max-wals": { type: "string" }, "quota-backend-bytes": { type: "string" },
    "max-learners": { type: "string" }, "strict-reconfig-check": { type: "string" },
    "auto-compaction-mode": { type: "string" }, "auto-compaction-retention": { type: "string" },
    "compaction-batch-limit": { type: "string" }, "compaction-sleep-interval": { type: "string" },
    "feature-gates": { type: "string" }, "corrupt-check-time": { type: "string" }, "compact-hash-check-time": { type: "string" },
    "watch-progress-notify-interval": { type: "string" },
    "grpc-keepalive-interval": { type: "string" }, "grpc-keepalive-timeout": { type: "string" }, "grpc-keepalive-min-time": { type: "string" },
    "warning-apply-duration": { type: "string" }, "warning-unary-request-duration": { type: "string" },
    "max-concurrent-streams": { type: "string" }, "tls-min-version": { type: "string" },
    "tls-max-version": { type: "string" }, "cipher-suites": { type: "string" },
    cors: { type: "string" }, "host-whitelist": { type: "string" },
    logger: { type: "string" }, "log-level": { type: "string" }, "log-format": { type: "string" }, "log-outputs": { type: "string" },
    "enable-log-rotation": { type: "boolean" }, "log-rotation-config-json": { type: "string" }, metrics: { type: "string" },
    "enable-distributed-tracing": { type: "boolean" }, "distributed-tracing-address": { type: "string" },
    "distributed-tracing-service-name": { type: "string" }, "distributed-tracing-instance-id": { type: "string" },
    "distributed-tracing-sampling-rate": { type: "string" },
    snapshot: { type: "string" }, "bump-revision": { type: "string" }, "mark-compacted": { type: "boolean" },
    debug: { type: "boolean" }, help: { type: "boolean", short: "h" }, version: { type: "boolean" },
} as const;

function normalizeArguments(args: string[]): string[] {
  const types: OptionTypes = cliOptions;
  return args.map((arg) => {
    const match = /^--([a-z][a-z-]*)=(.*)$/s.exec(arg);
    if (!match || types[match[1]!]?.type !== "boolean") return arg;
    return "--" + (booleanValue(match[2]!) ? "" : "no-") + match[1];
  });
}

function parseOptions(args: string[]) {
  try {
    return parseArgs({ args, allowPositionals: true, allowNegative: true, tokens: true, options: cliOptions });
  } catch (error) {
    if (error instanceof Error && "code" in error && error.code === "ERR_PARSE_ARGS_UNKNOWN_OPTION") {
      const message = error.message.split(". To specify a positional argument")[0];
      throw new Error(`${cliName}: ${message}\nRun ${cliName} --help for usage.`, { cause: error });
    }
    throw error;
  }
}

export async function main(args = process.argv.slice(2), onReady?: () => void): Promise<void> {
  const normalized = normalizeArguments(args);
  const parsed = parseOptions(normalized);
  let { values } = parsed;
  const { positionals } = parsed;
  if (!values.help && !values.version) {
    const file = values["config-file"] || process.env.ETCD_CONFIG_FILE;
    if (file) values = parseOptions(await configFileArguments(file, cliOptions)).values;
    else {
      const explicit = new Set(parsed.tokens.filter((token) => token.kind === "option").map((token) => token.name));
      values = parseOptions([...environmentArguments(cliOptions, explicit, process.env), ...normalized]).values;
    }
  }
  if (values.help) { process.stdout.write(help); return; }
  if (values.version) {
    const arch = process.arch === "x64" ? "amd64" : process.arch === "ia32" ? "386" : process.arch;
    process.stdout.write(`etcd Version: 3.7.0\nNode Version: ${process.version}\nOS/Arch: ${process.platform}/${arch}\n`);
    return;
  }
  const command = positionals[0] ?? "serve";
  if (positionals.length > 1 || !["serve", "restore"].includes(command)) throw new Error("Unknown command");
  if (command === "restore" && (!values.snapshot || !values["data-dir"])) {
    throw new Error("Restore requires --snapshot and a new --data-dir");
  }
  if (!["new", "existing"].includes(values["initial-cluster-state"])) throw new Error("Invalid initial cluster state");
  if (values["discovery-fallback"] !== undefined && !["exit", "proxy"].includes(values["discovery-fallback"])) {
    throw new Error("Invalid discovery fallback");
  }
  if (values["discovery-fallback"] === "proxy") throw new Error("Discovery fallback proxy is deprecated");
  if (values["v2-deprecation"] !== undefined && !values["v2-deprecation"].split(",").every((value) =>
    ["write-only", "write-only-skip-check", "write-only-drop-data", "gone"].includes(value))) {
    throw new Error(`invalid value ${JSON.stringify(values["v2-deprecation"])} for flag -v2-deprecation: invalid value ${JSON.stringify(values["v2-deprecation"])}`);
  }
  const [clientTls, peerTls, peerClientTls, secret, authToken] = await Promise.all([
    credentials(values["cert-file"], values["key-file"], values["trusted-ca-file"]),
    credentials(values["peer-cert-file"], values["peer-key-file"], values["peer-trusted-ca-file"]),
    credentials(values["peer-client-cert-file"], values["peer-client-key-file"], undefined),
    values["peer-secret-file"] ? readFile(values["peer-secret-file"]) : Promise.resolve(undefined),
    authTokenOptions(values["auth-token"], values["auth-token-ttl"]),
  ]);
  await credentials(values["client-cert-file"], values["client-key-file"], undefined);
  await Promise.all([values["client-crl-file"], values["peer-crl-file"]].map(async (path) => {
    if (path) revokedSerials(await readFile(path));
  }));
  const count = values["snapshot-count"] === undefined ? undefined : Number(values["snapshot-count"]);
  if (count !== undefined && (!Number.isSafeInteger(count) || count < 1)) throw new Error("Invalid snapshot count");
  const limit = (value: string | undefined): number | undefined => {
    if (value === undefined) return undefined;
    const parsed = Number(value);
    if (!/^\d+$/.test(value) || !Number.isSafeInteger(parsed)) throw new Error("Invalid request limit");
    return parsed;
  };
  const maxRequestBytes = limit(values["max-request-bytes"]), maxTxnOps = limit(values["max-txn-ops"]);
  const maxConcurrentStreams = limit(values["max-concurrent-streams"]);
  const backendBatchLimit = limit(values["backend-batch-limit"]);
  const bootstrapDefragThreshold = limit(values["bootstrap-defrag-threshold-megabytes"]);
  const compactionBatchLimit = limit(values["compaction-batch-limit"]);
  const tracingRate = limit(values["distributed-tracing-sampling-rate"]);
  const backendBatchIntervalMs = values["backend-batch-interval"] === undefined ? undefined : durationMs(values["backend-batch-interval"]);
  const maxSnapshots = limit(values["max-snapshots"]), maxWals = limit(values["max-wals"]);
  const snapshotCatchupEntries = limit(values["snapshot-catchup-entries"]);
  const maxLearners = limit(values["max-learners"]);
  const strictReconfig = values["strict-reconfig-check"];
  if (strictReconfig !== undefined && strictReconfig !== "true" && strictReconfig !== "false") {
    throw new Error("Invalid strict reconfiguration setting");
  }
  const bcryptCost = limit(values["bcrypt-cost"]);
  const selfSignedCertValidityYears = limit(values["self-signed-cert-validity"]);
  const heartbeat = limit(values["heartbeat-interval"]) ?? 100;
  const election = limit(values["election-timeout"]) ?? 1000;
  if (heartbeat < 1 || election < heartbeat * 5 || election > 50_000) throw new Error("Invalid Raft timing");
  const electionTicks = Math.floor(election / heartbeat);
  const timing = values["heartbeat-interval"] === undefined && values["election-timeout"] === undefined ? {} : {
    heartbeatMs: heartbeat, electionMinMs: electionTicks * heartbeat, electionMaxMs: 2 * electionTicks * heartbeat,
  };
  const quota = values["quota-backend-bytes"] === undefined ? undefined : Number(values["quota-backend-bytes"]);
  if (quota !== undefined && (!/^-?\d+$/.test(values["quota-backend-bytes"]!) || !Number.isSafeInteger(quota))) {
    throw new Error("Invalid backend quota");
  }
  const compactionMode = values["auto-compaction-mode"] ?? "periodic";
  const features = featureGates(values["feature-gates"] ?? "");
  if (compactionMode !== "periodic" && compactionMode !== "revision") throw new Error("Invalid auto-compaction mode");
  const watchProgressNotifyIntervalMs = values["watch-progress-notify-interval"] === undefined ? undefined
    : durationMs(values["watch-progress-notify-interval"]);
  const initial = values["initial-cluster"] ? cluster(values["initial-cluster"]) : undefined;
  const initialAdvertisePeerUrls = values["initial-advertise-peer-urls"] ? list(values["initial-advertise-peer-urls"]) : undefined;
  if (command === "restore") {
    restoreSnapshot(await readFile(values.snapshot!), {
      dataDir: values["data-dir"]!, name: values.name, listenPeerUrls: list(values["listen-peer-urls"]),
      ...(values["wal-dir"] ? { walDir: values["wal-dir"] } : {}),
      clusterToken: values["initial-cluster-token"], ...(initial ? { initialCluster: initial } : {}),
      ...(initialAdvertisePeerUrls ? { initialAdvertisePeerUrls } : {}),
      ...(values["bump-revision"] === undefined ? {} : { bumpRevision: values["bump-revision"] }),
      ...(values["mark-compacted"] === undefined ? {} : { markCompacted: values["mark-compacted"] }),
    });
    return;
  }
  const options: ServerOptions = {
    ...timing,
    ...(values["pre-vote"] === undefined ? {} : { preVote: values["pre-vote"] }),
    ...(values["initial-election-tick-advance"] === undefined ? {} : { initialElectionTickAdvance: values["initial-election-tick-advance"] }),
    ...(values["downgrade-check-time"] === undefined ? {} : { downgradeCheckTimeMs: durationMs(values["downgrade-check-time"]) }),
    ...(values["raft-read-timeout"] === undefined ? {} : { raftReadTimeoutMs: Math.max(5000, durationMs(values["raft-read-timeout"])) }),
    ...(values["raft-write-timeout"] === undefined ? {} : { raftWriteTimeoutMs: Math.max(5000, durationMs(values["raft-write-timeout"])) }),
    name: values.name, dataDir: values["data-dir"] ?? values.name + ".etcd",
    ...(values["force-new-cluster"] === undefined ? {} : { forceNewCluster: values["force-new-cluster"] }),
    ...(values["wal-dir"] ? { walDir: values["wal-dir"] } : {}),
    ...(values["socket-reuse-port"] === undefined ? {} : { socketReusePort: values["socket-reuse-port"] }),
    ...(values["socket-reuse-address"] === undefined ? {} : { socketReuseAddress: values["socket-reuse-address"] }),
    listenClientUrls: list(values["listen-client-urls"]), listenPeerUrls: list(values["listen-peer-urls"]),
    ...(values["listen-client-http-urls"] ? { listenClientHttpUrls: list(values["listen-client-http-urls"]) } : {}),
    ...(values["listen-metrics-urls"] ? { listenMetricsUrls: list(values["listen-metrics-urls"]) } : {}),
    clusterToken: values["initial-cluster-token"], joining: values["initial-cluster-state"] === "existing",
    ...(values["advertise-client-urls"] ? { advertiseClientUrls: list(values["advertise-client-urls"]) } : {}),
    ...(values["listen-gateway-url"] ? { listenGatewayUrl: values["listen-gateway-url"] } : {}),
    ...(values["enable-grpc-gateway"] === undefined ? {} : { enableGrpcGateway: values["enable-grpc-gateway"] }),
    ...((values["enable-pprof"] || values.debug || values["log-level"] === "debug") ? { enablePprof: true } : {}),
    ...(initial ? { initialCluster: initial } : {}), ...(secret ? { peerSecret: secret } : {}),
    ...(initialAdvertisePeerUrls ? { initialAdvertisePeerUrls } : {}),
    ...(authToken ? { authToken } : {}),
    ...(values["auto-tls"] === undefined ? {} : { autoTls: values["auto-tls"] }),
    ...(values["peer-auto-tls"] === undefined ? {} : { peerAutoTls: values["peer-auto-tls"] }),
    ...(selfSignedCertValidityYears === undefined ? {} : { selfSignedCertValidityYears }),
    ...(bcryptCost === undefined ? {} : { bcryptCost }),
    ...(clientTls ? { clientTls: { ...clientTls, requireClientCertificate: values["client-cert-auth"] ?? false,
      certificateAuth: values["client-cert-auth"] ?? false,
      ...(values["client-cert-allowed-cn"] ? { allowedCommonNames: list(values["client-cert-allowed-cn"]) } : {}),
      ...(values["client-cert-allowed-hostname"] ? { allowedHostnames: list(values["client-cert-allowed-hostname"]) } : {}),
      ...(values["client-crl-file"] ? { crlFile: values["client-crl-file"] } : {}) } satisfies ClientTlsOptions } : {}),
    ...(peerTls ? { peerTls: { ...peerTls, clientCertAuth: values["peer-client-cert-auth"] ?? false,
      ...(values["peer-skip-client-san-verification"] ? { skipClientSanVerification: true } : {}),
      ...(values["peer-cert-allowed-cn"] ? { allowedCommonNames: list(values["peer-cert-allowed-cn"]) } : {}),
      ...(values["peer-cert-allowed-hostname"] ? { allowedHostnames: list(values["peer-cert-allowed-hostname"]) } : {}),
      ...(values["peer-crl-file"] ? { crlFile: values["peer-crl-file"] } : {}) } satisfies PeerTls } : {}),
    ...(peerClientTls ? { peerClientTls: { certificateChain: peerClientTls.cert, privateKey: peerClientTls.key } } : {}),
    ...(count === undefined ? {} : { snapshotCount: count }),
    ...(snapshotCatchupEntries === undefined ? {} : { snapshotCatchupEntries }),
    ...(backendBatchLimit === undefined ? {} : { backendBatchLimit }),
    ...(backendBatchIntervalMs === undefined ? {} : { backendBatchIntervalMs }),
    ...(bootstrapDefragThreshold === undefined ? {} : { bootstrapDefragThresholdMegabytes: bootstrapDefragThreshold }),
    ...(compactionBatchLimit === undefined ? {} : { compactionBatchLimit }),
    ...(values["compaction-sleep-interval"] === undefined ? {} : { compactionSleepIntervalMs: durationMs(values["compaction-sleep-interval"]) }),
    ...(values["backend-bbolt-freelist-type"] === undefined ? {} : { freelistType: values["backend-bbolt-freelist-type"] === "array" ? "array" : "map" }),
    ...(values["memory-mlock"] === undefined ? {} : { memoryMlock: values["memory-mlock"] }),
    ...(values["unsafe-no-fsync"] === undefined ? {} : { unsafeNoFsync: values["unsafe-no-fsync"] }),
    ...(values["warning-apply-duration"] === undefined ? {} : { warningApplyDurationMs: durationMs(values["warning-apply-duration"], true) }),
    ...(values["warning-unary-request-duration"] === undefined ? {} : { warningUnaryRequestDurationMs: durationMs(values["warning-unary-request-duration"], true) }),
    ...(values.metrics === undefined ? {} : { metrics: values.metrics as NonNullable<ServerOptions["metrics"]> }),
    tracing: { enabled: values["enable-distributed-tracing"] ?? false,
      ...(values["distributed-tracing-address"] === undefined ? {} : { address: values["distributed-tracing-address"] }),
      ...(values["distributed-tracing-service-name"] === undefined ? {} : { serviceName: values["distributed-tracing-service-name"] }),
      ...(values["distributed-tracing-instance-id"] === undefined ? {} : { instanceId: values["distributed-tracing-instance-id"] }),
      ...(tracingRate === undefined ? {} : { samplingRatePerMillion: tracingRate }) },
    ...(maxRequestBytes === undefined ? {} : { maxRequestBytes }), ...(maxTxnOps === undefined ? {} : { maxTxnOps }),
    ...(maxSnapshots === undefined ? {} : { maxSnapshots }), ...(maxWals === undefined ? {} : { maxWals }),
    ...(maxLearners === undefined ? {} : { maxLearners }),
    ...(strictReconfig === undefined ? {} : { strictReconfigCheck: strictReconfig === "true" }),
    ...(quota === undefined ? {} : { quotaBackendBytes: quota }),
    featureGates: features,
    ...(values["corrupt-check-time"] === undefined ? {} : { corruptCheckIntervalMs: durationMs(values["corrupt-check-time"]) }),
    ...(values["compact-hash-check-time"] === undefined ? {} : { compactHashCheckIntervalMs: durationMs(values["compact-hash-check-time"]) }),
    autoCompactionMode: compactionMode,
    ...(values["auto-compaction-retention"] === undefined ? {} : { autoCompactionRetention: values["auto-compaction-retention"] }),
    ...(watchProgressNotifyIntervalMs === undefined ? {} : { watchProgressNotifyIntervalMs }),
    ...(values["grpc-keepalive-interval"] === undefined ? {} : { grpcKeepAliveIntervalMs: durationMs(values["grpc-keepalive-interval"]) }),
    ...(values["grpc-keepalive-timeout"] === undefined ? {} : { grpcKeepAliveTimeoutMs: durationMs(values["grpc-keepalive-timeout"]) }),
    ...(values["grpc-keepalive-min-time"] === undefined ? {} : { grpcKeepAliveMinTimeMs: durationMs(values["grpc-keepalive-min-time"]) }),
    ...(maxConcurrentStreams === undefined ? {} : { grpcMaxConcurrentStreams: maxConcurrentStreams }),
    ...(values["tls-min-version"] === undefined ? {} : { tlsMinVersion: values["tls-min-version"] as NonNullable<ServerOptions["tlsMinVersion"]> }),
    ...(values["tls-max-version"] === undefined ? {} : { tlsMaxVersion: values["tls-max-version"] as NonNullable<ServerOptions["tlsMaxVersion"]> }),
    ...(values["cipher-suites"] === undefined ? {} : { cipherSuites: values["cipher-suites"] ? list(values["cipher-suites"]) : [] }),
    ...(values.cors === undefined ? {} : { cors: values.cors ? list(values.cors) : [] }),
    ...(values["host-whitelist"] === undefined ? {} : { hostWhitelist: values["host-whitelist"] ? list(values["host-whitelist"]) : [] }),
    log: serverLogger({
      ...(values.logger === undefined ? {} : { logger: values.logger }),
      ...(values["log-level"] === undefined ? {} : { level: values["log-level"] }),
      ...(values["log-format"] === undefined ? {} : { format: values["log-format"] }),
      ...(values["log-outputs"] ? { outputs: list(values["log-outputs"]) } : {}),
      ...(values.debug === undefined ? {} : { debug: values.debug }),
      ...(values["enable-log-rotation"] === undefined ? {} : { rotation: values["enable-log-rotation"] }),
      ...(values["log-rotation-config-json"] === undefined ? {} : { rotationConfig: values["log-rotation-config-json"] }),
    }),
  };
  if (values["max-snapshots"] !== undefined) options.log?.("config.deprecated", {
    msg: "--max-snapshots is deprecated in 3.6 and will be decommissioned in 3.8.",
  });
  if (values["v2-deprecation"] !== undefined) options.log?.("config.deprecated", {
    msg: "--v2-deprecation is deprecated and scheduled for removal in v3.8. The default value is enforced, ignoring user input.",
  });
  const configured = await resolveBootstrap(options, await discoveryOptions(values));
  const server = configured.joining ? await createJoiningEtcdServer(configured) : createEtcdServer(configured);
  const readiness = new AbortController();
  const shutdown = () => {
    readiness.abort();
    void server.close().catch((error: unknown) => {
      process.stderr.write((error instanceof Error ? error.message : String(error)) + "\n");
      process.exitCode = 1;
    });
  };
  process.once("SIGINT", shutdown);
  process.once("SIGTERM", shutdown);
  try {
    await server.start();
    void (async () => {
      while (!readiness.signal.aborted) {
        try {
          await server.waitForReady();
          if (!readiness.signal.aborted) {
            options.log?.("server.ready", { memberId: server.status().memberId });
            options.log?.("server.serving", { memberId: server.status().memberId });
            onReady?.();
          }
          return;
        } catch {
          await delay(500, undefined, { signal: readiness.signal }).catch(() => {});
        }
      }
    })();
  }
  catch (error) {
    process.off("SIGINT", shutdown);
    process.off("SIGTERM", shutdown);
    throw error;
  }
}
