import type { AuthSnapshot } from "../core/auth.js";
import type { KeyValue, WatchEvent } from "../core/messages.js";
import { MvccStore, type MvccSnapshot } from "../core/mvcc.js";
import type { StateSnapshot } from "../core/state.js";
import { decodeMessage } from "../protocol/schema.js";
import { readFields } from "../protocol/wire.js";
import { BoltReader } from "./bolt.js";
import type { RaftConfState } from "../raft/codec.js";
import type { Configuration } from "../raft/types.js";

export function importEtcdConfiguration(data: Buffer, conf: RaftConfState | undefined, index: number): Configuration {
  if (conf && (conf.votersOutgoing.length || conf.learnersNext.length || conf.autoLeave)) throw new Error("Unsupported joint Raft configuration");
  const bolt = new BoltReader(data), meta = new Map(bolt.bucket("meta").map(({ key, value }) => [key.toString(), value]));
  if (meta.get("consistent_index")?.readBigUInt64BE(0) !== BigInt(index)) throw new Error("Etcd snapshot index does not match its backend");
  const members = bolt.bucket("members").map(({ key, value }) => {
    const member = JSON.parse(value.toString().replace(/("id"\s*:\s*)(\d+)/g, '$1"$2"')) as {
      id: string; name?: string; peerURLs?: string[] | null; clientURLs?: string[]; isLearner?: boolean;
    };
    if (!member.id || BigInt(member.id).toString(16) !== key.toString() ||
      member.peerURLs != null && !Array.isArray(member.peerURLs)) throw new Error("Invalid etcd member");
    return { id: member.id, name: member.name ?? "", peerUrls: member.peerURLs ?? [], clientUrls: member.clientURLs ?? [], learner: Boolean(member.isLearner) };
  });
  // On restart etcd rebuilds the Raft configuration from the backend's members.
  const voters = new Set(conf?.voters ?? members.filter((m) => !m.learner).map((m) => m.id));
  const learners = new Set(conf?.learners ?? members.filter((m) => m.learner).map((m) => m.id));
  if (!voters.size || members.length !== voters.size + learners.size ||
    members.some((m) => m.learner ? !learners.has(m.id) : !voters.has(m.id))) throw new Error("Etcd snapshot membership does not match Raft");
  const removed = bolt.bucket("members_removed").map(({ key }) => {
    if (!/^[0-9a-f]{1,16}$/.test(key.toString())) throw new Error("Invalid removed etcd member");
    return BigInt("0x" + key.toString()).toString();
  });
  return { members, ...(removed.length ? { removed } : {}) };
}

export function importEtcdSnapshot(data: Buffer): StateSnapshot {
  const bolt = new BoltReader(data);
  const meta = new Map(bolt.bucket("meta").map(({ key, value }) => [key.toString(), value]));
  const cluster = new Map(bolt.bucket("cluster").map(({ key, value }) => [key.toString(), value]));
  const downgrade = cluster.get("downgrade");
  const info = downgrade ? JSON.parse(downgrade.toString()) as { enabled: boolean; "target-version": string } : undefined;
  const finished = meta.get("finishedCompactRev")?.readBigUInt64BE(0) ?? -1n;
  const scheduled = meta.get("scheduledCompactRev")?.readBigUInt64BE(0) ?? -1n;
  const compactRevision = scheduled > finished ? scheduled : finished;
  let revision = compactRevision > 1n ? compactRevision : 1n;
  const histories = new Map<string, MvccSnapshot["entries"][number][1]>();
  const live = new Map<string, KeyValue>();
  const events = new Map<string, WatchEvent[]>();
  for (const { key: rev, value, bucket } of bolt.bucket("key")) {
    if (bucket || (rev.length !== 17 && rev.length !== 18) || rev[8] !== 0x5f || rev.length === 18 && rev[17] !== 0x74) {
      throw new Error("Invalid etcd revision key");
    }
    const main = rev.readBigUInt64BE(0), sub = Number(rev.readBigUInt64BE(9));
    if (main < 1n || main >= 1n << 63n || !Number.isSafeInteger(sub)) throw new Error("Invalid etcd revision");
    if (main > revision) revision = main;
    // etcdutl writes an empty revision marker when bumping a snapshot.
    if (rev.length === 17 && value.length === 0) continue;
    const raw = decodeMessage("mvccpb.KeyValue", value);
    const deleted = rev.length === 18;
    const kv: KeyValue = {
      key: Buffer.from(raw.key ?? []), value: Buffer.from(raw.value ?? []),
      create_revision: raw.create_revision ?? "0", mod_revision: main.toString(),
      version: raw.version ?? "0", lease: raw.lease ?? "0",
    };
    if (!kv.key.length || !deleted && raw.mod_revision !== main.toString()) throw new Error("Invalid etcd key value");
    const id = kv.key.toString("base64"), versions = histories.get(id) ?? [];
    versions.push({ kv, deleted, sub });
    histories.set(id, versions);
    const previous = live.get(id);
    if (main >= compactRevision) {
      const batch = events.get(main.toString()) ?? [];
      batch.push({ type: deleted ? "DELETE" : "PUT", kv, ...(previous && main > compactRevision ? { prev_kv: previous } : {}) });
      events.set(main.toString(), batch);
    }
    if (deleted) live.delete(id); else live.set(id, kv);
  }

  const leases: StateSnapshot["leases"]["leases"] = [];
  const now = BigInt(Date.now());
  for (const { value, bucket } of bolt.bucket("lease")) {
    if (bucket) throw new Error("Invalid etcd lease");
    const fields = readFields(value);
    const number = (field: number): bigint => {
      const raw = fields.get(field)?.[0] ?? 0n;
      if (typeof raw !== "bigint") throw new Error("Invalid etcd lease");
      return BigInt.asIntN(64, raw);
    };
    const id = number(1), ttl = number(2), remaining = number(3);
    if (!id || ttl <= 0n) throw new Error("Invalid etcd lease");
    leases.push({ id: id.toString(), ttl: ttl.toString(), deadline: (now + (remaining > 0n ? remaining : ttl) * 1000n).toString(),
      ...(remaining > 0n ? { checkpoint: remaining.toString() } : {}) });
  }

  const auth = new Map(bolt.bucket("auth").map(({ key, value }) => [key.toString(), value]));
  const authRevision = auth.get("authRevision");
  const users: AuthSnapshot["users"] = bolt.bucket("authUsers").map(({ value }) => {
    const user = decodeMessage("authpb.User", value);
    return [Buffer.from(user.name ?? []).toString(), { password: Buffer.from(user.password ?? []).toString("latin1"),
      noPassword: user.options?.no_password ?? false, roles: user.roles ?? [] }];
  });
  const roles: AuthSnapshot["roles"] = bolt.bucket("authRoles").map(({ value }) => {
    const role = decodeMessage("authpb.Role", value);
    return [Buffer.from(role.name ?? []).toString(), { permissions: (role.keyPermission ?? []).map((p: Record<string, any>) => {
      const permType = typeof p.permType === "string" ? ["READ", "WRITE", "READWRITE"].indexOf(p.permType) : p.permType ?? 0;
      if (permType < 0 || permType > 2) throw new Error("Invalid etcd permission");
      return { permType, key: Buffer.from(p.key ?? []), ...(p.range_end?.length ? { range_end: Buffer.from(p.range_end) } : {}) };
    }) }];
  });
  const alarms: StateSnapshot["alarms"] = [];
  for (const { key } of bolt.bucket("alarm")) {
    const alarm = decodeMessage("etcdserverpb.AlarmMember", key);
    if (alarm.alarm === "NOSPACE" || alarm.alarm === "CORRUPT") alarms.push({ memberId: alarm.memberID ?? "0", alarm: alarm.alarm });
  }
  let mvcc: MvccSnapshot = { revision: revision.toString(), compactRevision: finished.toString(),
    entries: [...histories], events: [...events] };
  if (scheduled > finished) {
    const store = new MvccStore();
    store.restore(mvcc);
    store.compact(scheduled);
    mvcc = store.snapshot();
  }
  return {
    versions: { cluster: cluster.get("clusterVersion")?.toString() ?? "", storage: meta.get("storageVersion")?.toString() ?? "3.7.0",
      ...(info ? { downgrade: { enabled: info.enabled, targetVersion: info["target-version"] ?? "" } } : {}) },
    mvcc,
    leases: { leases }, auth: { enabled: auth.get("authEnabled")?.[0] === 1,
      revision: (authRevision?.readBigUInt64BE(0) ?? 1n).toString(), users, roles }, alarms,
  };
}
