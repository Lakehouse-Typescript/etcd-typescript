import { lookup, resolveSrv } from "node:dns/promises";
import { isIP } from "node:net";
import { join, posix } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { CompactedError, EtcdClient } from "../client/client.js";
import type { ClientTls } from "../client/endpoint.js";
import { EtcdError, RpcCode } from "../core/errors.js";
import type { KeyValue } from "../core/messages.js";
import { memberId } from "../raft/identity.js";
import { peerOrigin, peerUrl } from "../raft/peer.js";
import { unixAddress } from "../protocol/address.js";
import { storedWalIdentity } from "../storage/wal.js";
import { identityFor } from "./config.js";
import type { ServerOptions } from "./index.js";

export interface DiscoveryOptions {
  endpoints?: readonly string[];
  token?: string;
  srv?: string;
  srvName?: string;
  username?: string;
  password?: string;
  tls?: ClientTls;
  insecureTransport?: boolean;
  insecureSkipTlsVerify?: boolean;
  dialTimeoutMs?: number;
  requestTimeoutMs?: number;
  keepAliveMs?: number;
  keepAliveTimeoutMs?: number;
  signal?: AbortSignal;
}

interface DnsResolver {
  srv: (name: string) => Promise<Array<{ name: string; port: number }>>;
  addresses: (name: string) => Promise<string[]>;
}

const resolver: DnsResolver = {
  srv: (name) => resolveSrv(name),
  addresses: async (name) => (await lookup(name, { all: true })).map((entry) => entry.address),
};

function advertised(options: ServerOptions): string[] {
  return [...(options.initialAdvertisePeerUrls ?? options.listenPeerUrls ??
    [options.listenPeerUrl ?? "http://127.0.0.1:2380"])].map((url) => peerOrigin(peerUrl(url)));
}

function clusterMap(entries: readonly string[]): Record<string, string[]> {
  const result: Record<string, string[]> = Object.create(null) as Record<string, string[]>;
  for (const entry of entries.flatMap((value) => value.split(","))) {
    const split = entry.indexOf("=");
    if (split < 1) throw new Error("Invalid discovery member");
    const name = entry.slice(0, split), url = peerOrigin(peerUrl(entry.slice(split + 1)));
    (result[name] ??= []).push(url);
  }
  return result;
}

export async function resolveDnsCluster(domain: string, serviceName: string, name: string, urls: readonly string[],
  dns: DnsResolver = resolver): Promise<Record<string, string[]>> {
  const local = new Map<string, string>();
  for (const value of urls) {
    const url = peerUrl(value), host = url.hostname.replace(/^\[|\]$/g, "");
    if (!["http:", "https:"].includes(url.protocol)) throw new Error("DNS discovery requires TCP peer URLs");
    const port = url.port || (url.protocol === "https:" ? "443" : "80");
    for (const address of await dns.addresses(host)) local.set(address + ":" + port, url.protocol);
  }
  const suffix = serviceName ? "-" + serviceName : "";
  const services = [["https", "etcd-server-ssl"], ["http", "etcd-server"]] as const;
  const entries: string[] = [];
  for (const [scheme, service] of services) {
    let records: Array<{ name: string; port: number }>;
    try { records = await dns.srv("_" + service + suffix + "._tcp." + domain); }
    catch { continue; }
    let number = 0;
    for (const record of records) {
      const host = record.name.replace(/\.$/, "");
      if (!host || !record.port) continue;
      let addresses: string[];
      try { addresses = await dns.addresses(host); } catch { continue; }
      const match = addresses.map((address) => local.get(address + ":" + record.port)).find(Boolean);
      if (match && match !== scheme + ":") continue;
      const target = isIP(host) === 6 ? "[" + host + "]" : host;
      entries.push((match ? name : String(number++)) + "=" + scheme + "://" + target + ":" + record.port);
    }
  }
  const cluster = clusterMap(entries);
  if (!Object.hasOwn(cluster, name)) throw new Error("The local member was not found in DNS discovery");
  return cluster;
}

function discoveryEndpoints(options: DiscoveryOptions): string[] {
  const secure = options.insecureTransport === false || Boolean(options.tls) || Boolean(options.insecureSkipTlsVerify);
  return (options.endpoints ?? []).map((value) => {
    if (!value.trim()) throw new Error("Discovery endpoints must not be empty");
    const unix = unixAddress(value);
    if (unix) return secure && !unix.secure ? "unixs:" + value.slice("unix:".length) : value;
    const source = value.includes("://") ? value : "http://" + value;
    const url = new URL(source);
    if (!["http:", "https:"].includes(url.protocol) || !url.hostname || url.username || url.password ||
      url.pathname !== "/" || url.search || url.hash) throw new Error("Invalid discovery endpoint");
    const port = source.match(/^[a-z][a-z0-9+.-]*:\/\/[^/?#]*:(\d+)(?:\/|$)/i)?.[1];
    if (secure) url.protocol = "https:";
    return url.protocol + "//" + url.hostname + (port ? ":" + port : "");
  });
}

async function retry<T>(action: () => Promise<T>, signal?: AbortSignal): Promise<T> {
  let wait = 100;
  while (true) {
    signal?.throwIfAborted();
    try { return await action(); }
    catch (error) {
      if (!(error instanceof EtcdError) || error.code !== RpcCode.Unavailable && error.code !== RpcCode.DeadlineExceeded) throw error;
      await delay(wait, undefined, signal ? { signal } : undefined);
      wait = Math.min(wait * 2, 30_000);
    }
  }
}

interface RegisteredMember { key: string; value: string; revision: bigint }

function registered(kvs: KeyValue[]): RegisteredMember[] {
  return kvs.map((kv) => ({ key: kv.key.toString().trim(), value: kv.value.toString().trim(),
    revision: BigInt(kv.create_revision) })).filter((member) => member.value.includes("="));
}

async function registryCluster(options: ServerOptions, discovery: DiscoveryOptions, urls: string[]): Promise<Record<string, string[]>> {
  const token = discovery.token!;
  const prefix = posix.join("/_etcd/registry", token);
  const membersKey = posix.join(prefix, "members");
  const id = BigInt(memberId(urls, token)).toString(16);
  const selfKey = posix.join(membersKey, id);
  const name = options.name ?? "default";
  const config = urls.map((url) => name + "=" + url).join(",");
  const callOptions = discovery.signal ? { signal: discovery.signal } : {};
  const client = new EtcdClient({
    endpoints: discoveryEndpoints(discovery),
    ...(discovery.tls || discovery.insecureSkipTlsVerify ? { tls: { ...discovery.tls,
      ...(discovery.insecureSkipTlsVerify ? { insecureSkipVerify: true } : {}) } } : {}),
    ...(discovery.username ? { username: discovery.username, password: discovery.password ?? "" } : {}),
    timeoutMs: discovery.requestTimeoutMs ?? 5000, connectTimeoutMs: discovery.dialTimeoutMs ?? 2000,
    channelOptions: {
      "grpc.keepalive_time_ms": discovery.keepAliveMs ?? 2000,
      "grpc.keepalive_timeout_ms": discovery.keepAliveTimeoutMs ?? 6000,
    },
  });
  try {
    const read = async () => {
      const size = await retry(() => client.get(posix.join(prefix, "_config/size"), callOptions), discovery.signal);
      if (!size) throw new Error("Discovery cluster size was not found");
      const count = Number(size.toString());
      if (!/^\+?\d+$/.test(size.toString()) || !Number.isSafeInteger(count) || count <= 0) throw new Error("Invalid discovery cluster size");
      const response = await retry(() => client.getPrefix(membersKey, {}, callOptions), discovery.signal);
      const members = registered(response.kvs).sort((a, b) => a.revision < b.revision ? -1 : a.revision > b.revision ? 1 : 0);
      const index = members.findIndex((member) => member.key === selfKey);
      if (index >= count || index < 0 && members.length >= count) throw new Error("Discovery cluster is full");
      return { count, members, revision: response.header.revision };
    };
    await read();
    await retry(() => client.put(selfKey, config, {}, callOptions), discovery.signal);
    let state = await read();
    while (state.members.length < state.count) {
      const revision = (BigInt(state.revision) + 1n).toString();
      try {
        for await (const response of client.watch(membersKey, { prefix: true, startRevision: revision, ...callOptions })) {
          if (response.events?.length) break;
        }
      } catch (error) { if (!(error instanceof CompactedError)) throw error; }
      discovery.signal?.throwIfAborted();
      state = await read();
    }
    return clusterMap(state.members.slice(0, state.count).map((member) => member.value));
  } finally { client.close(); }
}

export async function resolveBootstrap(options: ServerOptions, discovery: DiscoveryOptions = {}): Promise<ServerOptions> {
  const registry = Boolean(discovery.endpoints?.length), dns = Boolean(discovery.srv);
  if (registry !== Boolean(discovery.token)) throw new Error("Discovery endpoints and token are both required");
  if ((registry && dns) || ((registry || dns) && options.initialCluster)) throw new Error("Choose one cluster bootstrap method");
  if ((registry || dns) && options.joining) throw new Error("Discovery cannot be used when joining an existing cluster");
  if (!registry && !dns) return options;
  const configured = { ...options, ...(registry ? { clusterToken: discovery.token! } : {}),
    ...(dns && !options.peerTls?.ca ? { peerServerName: discovery.srv! } : {}) };
  const stored = storedWalIdentity(options.walDir || join(options.dataDir, "member", "wal"));
  if (stored) return { ...configured, identity: { ...identityFor(configured), ...stored } };
  const urls = advertised(configured), name = configured.name ?? "default";
  const initialCluster = registry ? await registryCluster(configured, discovery, urls)
    : await resolveDnsCluster(discovery.srv!, discovery.srvName ?? "", name, urls);
  return { ...configured, initialCluster,
    ...(dns ? { initialAdvertisePeerUrls: initialCluster[name]! } : {}) };
}
