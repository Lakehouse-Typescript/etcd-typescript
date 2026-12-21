import type { Snapshot } from "../raft/types.js";
import { encodeMessage } from "../protocol/schema.js";
import { encodeVarints } from "../protocol/wire.js";
import { type BoltEntry, type FreelistType, writeBolt } from "./bolt.js";

function uint64(value: bigint): Buffer {
  const bytes = Buffer.alloc(8);
  bytes.writeBigUInt64BE(BigInt.asUintN(64, value));
  return bytes;
}

function revisionKey(main: bigint, sub = 0, deleted = false): Buffer {
  const bytes = Buffer.alloc(deleted ? 18 : 17);
  bytes.writeBigUInt64BE(main);
  bytes[8] = 0x5f;
  bytes.writeBigUInt64BE(BigInt(sub), 9);
  if (deleted) bytes[17] = 0x74;
  return bytes;
}

function entry(key: string | Buffer, value: string | Buffer): BoltEntry {
  return { key: Buffer.from(key), value: Buffer.from(value), bucket: false };
}

function idList(ids: string[]): string {
  return ids.map((id) => {
    const n = BigInt(id);
    if (n <= 0n || n >= 1n << 64n) throw new Error("Invalid member ID");
    return n.toString();
  }).join(",");
}

// Write the etcd 3.7 backend schema, including the revision keys used by its MVCC index.
export function exportEtcdSnapshot(snapshot: Snapshot, minimumSize = 0, freelistType: FreelistType = "map"): Buffer {
  const { state, configuration } = snapshot;
  const keys: BoltEntry[] = [];
  let latest = 1n;
  for (const [, versions] of state.mvcc.entries) for (const { kv, deleted, sub } of versions) {
    const main = BigInt(kv.mod_revision);
    if (main > latest) latest = main;
    keys.push(entry(revisionKey(main, sub, deleted), encodeMessage("mvccpb.KeyValue", deleted ? { key: kv.key } : { ...kv })));
  }
  const revision = BigInt(state.mvcc.revision), compact = BigInt(state.mvcc.compactRevision);
  if (revision > latest) keys.push(entry(revisionKey(revision), Buffer.alloc(0)));

  const voters = configuration.members.filter((m) => !m.learner).map((m) => m.id);
  const learners = configuration.members.filter((m) => m.learner).map((m) => m.id);
  const confState = `{"voters":[${idList(voters)}]${learners.length ? `,"learners":[${idList(learners)}]` : ""},"auto_leave":false}`;
  const versions = state.versions ?? { cluster: "3.7.0", storage: "3.7.0" };
  const meta = [entry("consistent_index", uint64(BigInt(snapshot.index))), entry("term", uint64(BigInt(snapshot.term))),
    entry("storageVersion", versions.storage), entry("confState", confState)];
  if (compact >= 0n) {
    meta.push(entry("finishedCompactRev", revisionKey(compact)), entry("scheduledCompactRev", revisionKey(compact)));
  }
  const members = configuration.members.map((member) => {
    const id = idList([member.id]);
    const attributes = JSON.stringify({ peerURLs: member.peerUrls, ...(member.learner ? { isLearner: true } : {}),
      ...(member.name ? { name: member.name } : {}), ...(member.clientUrls.length ? { clientURLs: member.clientUrls } : {}) });
    return entry(BigInt(id).toString(16), `{"id":${id},${attributes.slice(1)}`);
  });
  const leases = state.leases.leases.map((lease) => {
    const id = BigInt(lease.id), ttl = BigInt(lease.ttl);
    return entry(uint64(id), encodeVarints([[1, id], [2, ttl], [3, BigInt(lease.checkpoint ?? "0")]]));
  });
  const users = state.auth.users.map(([name, user]) => entry(name, encodeMessage("authpb.User", {
    name: Buffer.from(name), password: Buffer.from(user.password, "latin1"), roles: user.roles, options: { no_password: user.noPassword },
  })));
  const roles = state.auth.roles.map(([name, role]) => entry(name, encodeMessage("authpb.Role", {
    name: Buffer.from(name), keyPermission: role.permissions.map((p) => ({ ...p })),
  })));
  const auth = [entry("authRevision", uint64(BigInt(state.auth.revision)))];
  if (state.auth.enabled) auth.push(entry("authEnabled", Buffer.from([1])));
  const alarms = state.alarms.map((a) => entry(encodeMessage("etcdserverpb.AlarmMember", {
    memberID: a.memberId, alarm: a.alarm,
  }), Buffer.alloc(0)));
  return writeBolt(new Map([
    ["key", keys], ["meta", meta], ["lease", leases], ["alarm", alarms],
    ["cluster", [...(versions.cluster ? [entry("clusterVersion", versions.cluster)] : []), ...(versions.downgrade ? [entry("downgrade", JSON.stringify({
      "target-version": versions.downgrade.targetVersion, enabled: versions.downgrade.enabled,
    }))] : [])]], ["members", members], ["members_removed", (configuration.removed ?? []).map((id) => entry(BigInt(id).toString(16), "removed"))],
    ["auth", auth], ["authUsers", users], ["authRoles", roles],
  ]), minimumSize, freelistType);
}
