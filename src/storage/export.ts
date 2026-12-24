import type { AuthSnapshot } from "../core/auth.js";
import type { LeaseRecord } from "../core/leases.js";
import type { Alarm, VersionState } from "../core/state.js";
import type { Configuration, Snapshot } from "../raft/types.js";
import { encodeKeyValue, encodeTombstone, revisionKey } from "../protocol/kv-codec.js";
import { encodeMessage } from "../protocol/schema.js";
import { encodeVarints } from "../protocol/wire.js";
import { type BoltEntry, type FreelistType, writeBolt } from "./bolt.js";

function uint64(value: bigint): Buffer {
  const bytes = Buffer.alloc(8);
  bytes.writeBigUInt64BE(BigInt.asUintN(64, value));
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

// These functions write the buckets of the etcd 3.7 backend schema.

export function metaEntries(position: { index: number; term: number; configuration: Configuration }, storageVersion: string,
  scheduled: number, finished = scheduled): BoltEntry[] {
  const { members } = position.configuration;
  const voters = members.filter((m) => !m.learner).map((m) => m.id), learners = members.filter((m) => m.learner).map((m) => m.id);
  const confState = `{"voters":[${idList(voters)}]${learners.length ? `,"learners":[${idList(learners)}]` : ""},"auto_leave":false}`;
  return [entry("consistent_index", uint64(BigInt(position.index))), entry("term", uint64(BigInt(position.term))),
    entry("storageVersion", storageVersion), entry("confState", confState),
    ...(finished >= 0 ? [entry("finishedCompactRev", revisionKey(finished))] : []),
    ...(scheduled >= 0 ? [entry("scheduledCompactRev", revisionKey(scheduled))] : [])];
}

export function memberEntries(configuration: Configuration): BoltEntry[] {
  return configuration.members.map((member) => {
    const id = idList([member.id]);
    const attributes = JSON.stringify({ peerURLs: member.peerUrls, ...(member.learner ? { isLearner: true } : {}),
      ...(member.name ? { name: member.name } : {}), ...(member.clientUrls.length ? { clientURLs: member.clientUrls } : {}) });
    return entry(BigInt(id).toString(16), `{"id":${id},${attributes.slice(1)}`);
  });
}

export function removedMemberEntries(configuration: Configuration): BoltEntry[] {
  return (configuration.removed ?? []).map((id) => entry(BigInt(id).toString(16), "removed"));
}

export function clusterEntries({ cluster, downgrade }: VersionState): BoltEntry[] {
  return [...(cluster ? [entry("clusterVersion", cluster)] : []), ...(downgrade ? [entry("downgrade", JSON.stringify({
    "target-version": downgrade.targetVersion, enabled: downgrade.enabled }))] : [])];
}

export function leaseKey(id: string): Buffer { return uint64(BigInt(id)); }
export function leaseValue(lease: LeaseRecord): Buffer {
  return encodeVarints([[1, BigInt(lease.id)], [2, BigInt(lease.ttl)], [3, BigInt(lease.checkpoint ?? "0")]]);
}

export function alarmEntries(alarms: readonly Alarm[]): BoltEntry[] {
  return alarms.map((a) => entry(encodeMessage("etcdserverpb.AlarmMember", { memberID: a.memberId, alarm: a.alarm }), Buffer.alloc(0)));
}

export function authEntries(auth: AuthSnapshot): { auth: BoltEntry[]; authUsers: BoltEntry[]; authRoles: BoltEntry[] } {
  return {
    auth: [entry("authRevision", uint64(BigInt(auth.revision))), ...(auth.enabled ? [entry("authEnabled", Buffer.from([1]))] : [])],
    authUsers: auth.users.map(([name, user]) => entry(name, encodeMessage("authpb.User", {
      name: Buffer.from(name), password: Buffer.from(user.password, "latin1"), roles: user.roles, options: { no_password: user.noPassword },
    }))),
    authRoles: auth.roles.map(([name, role]) => entry(name, encodeMessage("authpb.Role", {
      name: Buffer.from(name), keyPermission: role.permissions.map((p) => ({ ...p })),
    }))),
  };
}

/** Writes a whole backend file for a state in memory. A running member changes its file in place instead. */
export function exportEtcdSnapshot(snapshot: Snapshot, minimumSize = 0, freelistType: FreelistType = "map"): Buffer {
  const { state, configuration } = snapshot, keys: BoltEntry[] = [];
  let latest = 1;
  for (const [, versions] of state.mvcc.entries) for (const { kv, deleted, sub } of versions) {
    const main = Number(kv.mod_revision);
    if (main > latest) latest = main;
    keys.push({ key: revisionKey(main, sub, deleted), value: deleted ? encodeTombstone(kv.key) : encodeKeyValue(kv), bucket: false });
  }
  const revision = Number(state.mvcc.revision);
  if (revision > latest) keys.push({ key: revisionKey(revision), value: Buffer.alloc(0), bucket: false });
  const versions = state.versions ?? { cluster: "3.7.0", storage: "3.7.0" }, auth = authEntries(state.auth);
  return writeBolt(new Map([
    ["key", keys], ["meta", metaEntries(snapshot, versions.storage, Number(state.mvcc.compactRevision))],
    ["lease", state.leases.leases.map((lease) => entry(leaseKey(lease.id), leaseValue(lease)))], ["alarm", alarmEntries(state.alarms)],
    ["cluster", clusterEntries(versions)], ["members", memberEntries(configuration)],
    ["members_removed", removedMemberEntries(configuration)],
    ["auth", auth.auth], ["authUsers", auth.authUsers], ["authRoles", auth.authRoles],
  ]), minimumSize, freelistType);
}
