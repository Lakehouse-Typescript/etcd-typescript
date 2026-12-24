import type { AuthSnapshot } from "../core/auth.js";
import type { LeaseSnapshot } from "../core/leases.js";
import type { KeyValue } from "../core/messages.js";
import { EtcdState, type Alarm, type StateSnapshot, type VersionState } from "../core/state.js";
import { decodeKeyValue } from "../protocol/kv-codec.js";
import { decodeMessage } from "../protocol/schema.js";
import { readFields } from "../protocol/wire.js";
import type { RaftConfState } from "../raft/codec.js";
import type { Configuration } from "../raft/types.js";
import type { BoltEntry } from "./bolt-page.js";
import { BoltReader } from "./bolt.js";

export interface StoredRevision { kv?: KeyValue; deleted: boolean; main: number; sub: number }

/** What a backend file holds. The small buckets keep their bytes, by the latin1 text of their keys. */
export class BackendContents {
  readonly revisions: StoredRevision[] = [];
  readonly buckets = new Map<string, Map<string, Buffer>>();

  add(name: string, { key, value, bucket }: BoltEntry): void {
    if (name === "key") {
      if (bucket) throw new Error("Invalid etcd revision key");
      this.revisions.push(decodeRevision(key, value));
      return;
    }
    let entries = this.buckets.get(name);
    if (!entries) this.buckets.set(name, entries = new Map());
    if (bucket) throw new Error("Invalid etcd bucket " + name);
    entries.set(key.toString("latin1"), value);
  }

  get(bucket: string, key: string): Buffer | undefined { return this.buckets.get(bucket)?.get(key); }
  values(bucket: string): Buffer[] { return [...this.buckets.get(bucket)?.values() ?? []]; }
  keys(bucket: string): string[] { return [...this.buckets.get(bucket)?.keys() ?? []]; }

  /** A number of the `meta` bucket: an index, or the main part of a revision. */
  number(key: string): number | undefined {
    const value = this.get("meta", key);
    if (!value) return undefined;
    if (value.length < 8) throw new Error("Invalid etcd backend index");
    const number = Number(value.readBigUInt64BE());
    if (!Number.isSafeInteger(number)) throw new Error("Etcd backend index exceeds the supported integer range");
    return number;
  }
}

function decodeRevision(key: Buffer, value: Buffer): StoredRevision {
  if (key.length !== 17 && key.length !== 18 || key[8] !== 0x5f || key.length === 18 && key[17] !== 0x74) {
    throw new Error("Invalid etcd revision key");
  }
  const main = key.readUInt32BE(0) * 0x100000000 + key.readUInt32BE(4), sub = key.readUInt32BE(9) * 0x100000000 + key.readUInt32BE(13);
  if (main < 1 || !Number.isSafeInteger(main) || !Number.isSafeInteger(sub)) throw new Error("Invalid etcd revision");
  const deleted = key.length === 18;
  // etcdutl writes an empty revision marker when bumping a snapshot.
  if (!deleted && !value.length) return { deleted, main, sub };
  const kv = decodeKeyValue(value), revision = `${main}` as `${bigint}`;
  if (!kv.key.length || !deleted && kv.mod_revision !== revision) throw new Error("Invalid etcd key value");
  kv.mod_revision = revision;
  return { kv, deleted, main, sub };
}

export function decodeConfiguration(contents: BackendContents, conf: RaftConfState | undefined, index: number): Configuration {
  if (conf && (conf.votersOutgoing.length || conf.learnersNext.length || conf.autoLeave)) throw new Error("Unsupported joint Raft configuration");
  if (contents.number("consistent_index") !== index) throw new Error("Etcd snapshot index does not match its backend");
  const members = [...contents.buckets.get("members") ?? []].map(([key, value]) => {
    const member = JSON.parse(value.toString().replace(/("id"\s*:\s*)(\d+)/g, '$1"$2"')) as {
      id: string; name?: string; peerURLs?: string[] | null; clientURLs?: string[]; isLearner?: boolean;
    };
    if (!member.id || BigInt(member.id).toString(16) !== key ||
      member.peerURLs != null && !Array.isArray(member.peerURLs)) throw new Error("Invalid etcd member");
    return { id: member.id, name: member.name ?? "", peerUrls: member.peerURLs ?? [], clientUrls: member.clientURLs ?? [], learner: Boolean(member.isLearner) };
  });
  // On restart etcd rebuilds the Raft configuration from the backend's members.
  const voters = new Set(conf?.voters ?? members.filter((m) => !m.learner).map((m) => m.id));
  const learners = new Set(conf?.learners ?? members.filter((m) => m.learner).map((m) => m.id));
  if (!voters.size || members.length !== voters.size + learners.size ||
    members.some((m) => m.learner ? !learners.has(m.id) : !voters.has(m.id))) throw new Error("Etcd snapshot membership does not match Raft");
  const removed = contents.keys("members_removed").map((key) => {
    if (!/^[0-9a-f]{1,16}$/.test(key)) throw new Error("Invalid removed etcd member");
    return BigInt("0x" + key).toString();
  });
  return { members, ...(removed.length ? { removed } : {}) };
}

function decodeLeases(contents: BackendContents): LeaseSnapshot {
  const now = BigInt(Date.now());
  return { leases: contents.values("lease").map((value) => {
    const fields = readFields(value);
    const number = (field: number): bigint => {
      const raw = fields.get(field)?.[0] ?? 0n;
      if (typeof raw !== "bigint") throw new Error("Invalid etcd lease");
      return BigInt.asIntN(64, raw);
    };
    const id = number(1), ttl = number(2), remaining = number(3);
    if (!id || ttl <= 0n) throw new Error("Invalid etcd lease");
    return { id: id.toString(), ttl: ttl.toString(), deadline: (now + (remaining > 0n ? remaining : ttl) * 1000n).toString(),
      ...(remaining > 0n ? { checkpoint: remaining.toString() } : {}) };
  }) };
}

function decodeAuth(contents: BackendContents): AuthSnapshot {
  const users: AuthSnapshot["users"] = contents.values("authUsers").map((value) => {
    const user = decodeMessage("authpb.User", value);
    return [Buffer.from(user.name ?? []).toString(), { password: Buffer.from(user.password ?? []).toString("latin1"),
      noPassword: user.options?.no_password ?? false, roles: user.roles ?? [] }];
  });
  const roles: AuthSnapshot["roles"] = contents.values("authRoles").map((value) => {
    const role = decodeMessage("authpb.Role", value);
    return [Buffer.from(role.name ?? []).toString(), { permissions: (role.keyPermission ?? []).map((p: Record<string, any>) => {
      const permType = typeof p.permType === "string" ? ["READ", "WRITE", "READWRITE"].indexOf(p.permType) : p.permType ?? 0;
      if (permType < 0 || permType > 2) throw new Error("Invalid etcd permission");
      return { permType, key: Buffer.from(p.key ?? []), ...(p.range_end?.length ? { range_end: Buffer.from(p.range_end) } : {}) };
    }) }];
  });
  return { enabled: contents.get("auth", "authEnabled")?.[0] === 1,
    revision: (contents.get("auth", "authRevision")?.readBigUInt64BE(0) ?? 1n).toString(), users, roles };
}

function decodeAlarms(contents: BackendContents): Alarm[] {
  const alarms: Alarm[] = [];
  for (const key of contents.keys("alarm")) {
    const alarm = decodeMessage("etcdserverpb.AlarmMember", Buffer.from(key, "latin1"));
    if (alarm.alarm === "NOSPACE" || alarm.alarm === "CORRUPT") alarms.push({ memberId: alarm.memberID ?? "0", alarm: alarm.alarm });
  }
  return alarms;
}

function decodeVersions(contents: BackendContents): VersionState {
  const downgrade = contents.get("cluster", "downgrade");
  const info = downgrade ? JSON.parse(downgrade.toString()) as { enabled: boolean; "target-version": string } : undefined;
  return { cluster: contents.get("cluster", "clusterVersion")?.toString() ?? "", storage: contents.get("meta", "storageVersion")?.toString() ?? "3.7.0",
    ...(info ? { downgrade: { enabled: info.enabled, targetVersion: info["target-version"] ?? "" } } : {}) };
}

/** Checks all contents before it returns, so that the caller can then replace a state without a failure half-way. */
export function decodeState(contents: BackendContents): (state: EtcdState, saved: boolean) => void {
  const finished = contents.number("finishedCompactRev") ?? -1, scheduled = contents.number("scheduledCompactRev") ?? -1;
  const rest = { leases: decodeLeases(contents), auth: decodeAuth(contents), alarms: decodeAlarms(contents), versions: decodeVersions(contents) };
  return (state, saved) => {
    state.mvcc.load(contents.revisions, 1, Math.max(scheduled, finished), finished, saved);
    state.restoreRest(rest);
  };
}

function readContents(data: Buffer): BackendContents {
  const bolt = new BoltReader(data), contents = new BackendContents();
  for (const name of bolt.bucketNames()) for (const entry of bolt.bucket(name)) contents.add(name, entry);
  return contents;
}

export function importEtcdSnapshot(data: Buffer): StateSnapshot {
  const state = new EtcdState(128, 10, 0n);
  decodeState(readContents(data))(state, false);
  state.mvcc.stopCompaction();
  return state.snapshot();
}
