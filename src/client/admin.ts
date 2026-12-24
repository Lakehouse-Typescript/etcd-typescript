import type { Header, Int64, Int64Text } from "../core/messages.js";
import type { EtcdClient, Key } from "./client.js";
import { namedOption, splitReadOptions } from "./options.js";
import type { CallOptions } from "./transport.js";

/** A member of the cluster. */
export interface Member {
  ID: Int64Text;
  /** The configured name. Missing until the member has started for the first time. */
  name?: string;
  /** Where other members reach it. */
  peerURLs: string[];
  /** Where clients reach it. Empty until the member has started. */
  clientURLs: string[];
  /** Whether it receives data without voting. */
  isLearner?: boolean;
}

/** A permission as etcd stores it. `grantPermission` also takes text keys and `prefix`. */
export interface Permission {
  permType: "READ" | "WRITE" | "READWRITE" | number;
  key: Uint8Array;
  range_end?: Uint8Array;
}

/** What a role may do with a key, with every key of a prefix, or with every key up to `rangeEnd`. An empty prefix stands for all keys. */
export interface PermissionGrant {
  /** What the role may do. */
  permType: "READ" | "WRITE" | "READWRITE";
  /** The key, or the prefix when `prefix` is on. */
  key: Key;
  /** Allow every key that starts with `key`. An empty key allows all keys. */
  prefix?: boolean | undefined;
  /** Allow every key from `key` up to this one, which is not included. */
  rangeEnd?: Key | undefined;
}

/** The state of the member that answered. */
export interface MaintenanceStatus {
  header: Header;
  /** The etcd version that the member is compatible with. */
  version: string;
  /** The ID of the leader, or `"0"` when there is none. */
  leader: Int64Text;
  raftIndex: Int64Text;
  raftTerm: Int64Text;
  raftAppliedIndex: Int64Text;
  /** Bytes of the database file. */
  dbSize: Int64Text;
  /** Bytes in use. Defragmentation returns the difference to `dbSize`. */
  dbSizeInUse: Int64Text;
  /** Bytes that the database may reach before etcd rejects writes. */
  dbSizeQuota: Int64Text;
  downgradeInfo: { enabled: boolean; targetVersion: string };
  /** Whether the member receives data without voting. */
  isLearner: boolean;
  /** Problems of the member, such as active alarms. */
  errors: string[];
  storageVersion?: string;
}

/** A part of a snapshot. Write the `blob` of each part to a file, in order. */
export interface SnapshotChunk {
  header?: Header;
  /** The next bytes of the snapshot. */
  blob: Buffer;
  /** The bytes that follow after this part. */
  remaining_bytes?: Int64Text;
  version?: string;
}

/** A response that has nothing but the header. */
export interface HeaderResponse { header: Header }
/** A response with the members after the call. */
export interface MembersResponse extends HeaderResponse { members: Member[] }

function normalizeMember(member: Member): Member {
  return { ...member, ID: member.ID ?? "0", peerURLs: member.peerURLs ?? [],
    clientURLs: member.clientURLs ?? [], isLearner: member.isLearner ?? false };
}

function normalizeMembers<T extends MembersResponse>(result: T): T {
  return { ...result, members: (result.members ?? []).map(normalizeMember) };
}

/** The members of a cluster, as `client.cluster`. */
export class ClusterClient {
  constructor(private readonly client: EtcdClient) {}

  /** Lists the members. With `linearizable: false` the connected member answers on its own, which also works without a leader. */
  list(options?: CallOptions & { linearizable?: boolean | undefined }): Promise<MembersResponse>;
  /** @deprecated Use one options object: `list({ linearizable: false, signal })`. */
  list(linearizable: boolean | undefined, options?: CallOptions): Promise<MembersResponse>;
  async list(options?: boolean | CallOptions, legacyCall?: CallOptions): Promise<MembersResponse> {
    const { linearizable = true, ...call } = namedOption<CallOptions & { linearizable?: boolean | undefined }>("linearizable", options, legacyCall);
    return normalizeMembers(await this.client.rpc("Cluster", "MemberList", { linearizable }, call, true));
  }

  /** Adds a member. A learner receives the data but does not vote until `promote`. */
  add(peerURLs: readonly string[], options?: CallOptions & { isLearner?: boolean | undefined }): Promise<MembersResponse & { member: Member }>;
  /** @deprecated Use one options object: `add(peerURLs, { isLearner: true, signal })`. */
  add(peerURLs: readonly string[], isLearner: boolean | undefined, options?: CallOptions): Promise<MembersResponse & { member: Member }>;
  async add(peerURLs: readonly string[], options?: boolean | CallOptions, legacyCall?: CallOptions): Promise<MembersResponse & { member: Member }> {
    const { isLearner = false, ...call } = namedOption<CallOptions & { isLearner?: boolean | undefined }>("isLearner", options, legacyCall);
    const result = await this.client.rpc<MembersResponse & { member: Member }>("Cluster", "MemberAdd", { peerURLs, isLearner }, call);
    return { ...normalizeMembers(result), member: normalizeMember(result.member) };
  }

  /** Removes a member. */
  async remove(ID: Int64, options?: CallOptions): Promise<MembersResponse> {
    return normalizeMembers(await this.client.rpc("Cluster", "MemberRemove", { ID }, options));
  }

  /** Changes the peer URLs of a member. */
  async update(ID: Int64, peerURLs: readonly string[], options?: CallOptions): Promise<MembersResponse> {
    return normalizeMembers(await this.client.rpc("Cluster", "MemberUpdate", { ID, peerURLs }, options));
  }

  /** Turns a learner into a voting member, once it has caught up. */
  async promote(ID: Int64, options?: CallOptions): Promise<MembersResponse> {
    return normalizeMembers(await this.client.rpc("Cluster", "MemberPromote", { ID }, options));
  }
}

/** Users, roles, and permissions, as `client.auth`. */
export class AuthClient {
  constructor(private readonly client: EtcdClient) {}

  /** Tells whether authentication is on. */
  async status(options?: CallOptions): Promise<HeaderResponse & { enabled: boolean; authRevision: Int64Text }> {
    const result = await this.client.rpc<HeaderResponse & { enabled: boolean; authRevision: Int64Text }>("Auth", "AuthStatus", {}, options, true);
    return { ...result, enabled: result.enabled ?? false, authRevision: result.authRevision ?? "0" };
  }

  /** Signs in and returns a token. A client with `username` and `password` does this on its own. */
  authenticate(name: string, password: string, options?: CallOptions): Promise<HeaderResponse & { token: string }> {
    return this.client.rpc("Auth", "Authenticate", { name, password }, options);
  }

  /** Turns authentication on. The user `root` with the role `root` must exist, and this client needs their credentials afterwards. */
  enable(options?: CallOptions): Promise<HeaderResponse> { return this.client.rpc("Auth", "AuthEnable", {}, options); }
  /** Turns authentication off. */
  disable(options?: CallOptions): Promise<HeaderResponse> { return this.client.rpc("Auth", "AuthDisable", {}, options); }

  /** Adds a user who signs in with a password. */
  addUser(name: string, password: string, options?: CallOptions): Promise<HeaderResponse>;
  /** Adds a user who signs in with a client certificate. */
  addUser(name: string, options: CallOptions & { noPassword: true }): Promise<HeaderResponse>;
  /** @deprecated Use one options object: `addUser(name, { noPassword: true, signal })`. */
  addUser(name: string, password: string, noPassword: boolean | undefined, options?: CallOptions): Promise<HeaderResponse>;
  addUser(name: string, password: string | (CallOptions & { noPassword: true }), options?: boolean | CallOptions,
    legacyCall?: CallOptions): Promise<HeaderResponse> {
    const { noPassword = false, ...call } = typeof password === "string" ?
      namedOption<CallOptions & { noPassword?: boolean | undefined }>("noPassword", options, legacyCall) : password;
    return this.client.rpc("Auth", "UserAdd", { name, password: typeof password === "string" ? password : "",
      options: { no_password: noPassword } }, call);
  }

  /** Lists the roles of a user. */
  async getUser(name: string, options?: CallOptions): Promise<HeaderResponse & { roles: string[] }> {
    const result = await this.client.rpc<HeaderResponse & { roles: string[] }>("Auth", "UserGet", { name }, options, true);
    return { ...result, roles: result.roles ?? [] };
  }

  /** Lists the user names. */
  async listUsers(options?: CallOptions): Promise<HeaderResponse & { users: string[] }> {
    const result = await this.client.rpc<HeaderResponse & { users: string[] }>("Auth", "UserList", {}, options, true);
    return { ...result, users: result.users ?? [] };
  }

  /** Deletes a user. */
  deleteUser(name: string, options?: CallOptions): Promise<HeaderResponse> {
    return this.client.rpc("Auth", "UserDelete", { name }, options);
  }

  /** Sets a new password. */
  changePassword(name: string, password: string, options?: CallOptions): Promise<HeaderResponse> {
    return this.client.rpc("Auth", "UserChangePassword", { name, password }, options);
  }

  /** Gives a user a role. */
  grantRole(user: string, role: string, options?: CallOptions): Promise<HeaderResponse> {
    return this.client.rpc("Auth", "UserGrantRole", { user, role }, options);
  }

  /** Takes a role from a user. */
  revokeRole(name: string, role: string, options?: CallOptions): Promise<HeaderResponse> {
    return this.client.rpc("Auth", "UserRevokeRole", { name, role }, options);
  }

  /** Creates a role. It allows nothing until `grantPermission`. */
  addRole(name: string, options?: CallOptions): Promise<HeaderResponse> {
    return this.client.rpc("Auth", "RoleAdd", { name }, options);
  }

  /** Lists the permissions of a role. */
  async getRole(role: string, options?: CallOptions): Promise<HeaderResponse & { perm: Permission[] }> {
    const result = await this.client.rpc<HeaderResponse & { perm: Permission[] }>("Auth", "RoleGet", { role }, options, true);
    return { ...result, perm: result.perm ?? [] };
  }

  /** Lists the role names. */
  async listRoles(options?: CallOptions): Promise<HeaderResponse & { roles: string[] }> {
    const result = await this.client.rpc<HeaderResponse & { roles: string[] }>("Auth", "RoleList", {}, options, true);
    return { ...result, roles: result.roles ?? [] };
  }

  /** Deletes a role. */
  deleteRole(role: string, options?: CallOptions): Promise<HeaderResponse> {
    return this.client.rpc("Auth", "RoleDelete", { role }, options);
  }

  /** Lets a role read or write keys: `grantPermission("app", { permType: "READWRITE", key: "/app/", prefix: true })`. */
  grantPermission(role: string, permission: PermissionGrant | Permission, options?: CallOptions): Promise<HeaderResponse> {
    const { key, ...range } = permission;
    return this.client.rpc("Auth", "RoleGrantPermission", { name: role, perm: splitReadOptions(key, range).request }, options);
  }

  /** Removes a permission. Name the same key, `prefix`, or `rangeEnd` as in the grant. */
  revokePermission(role: string, key: Key, options?: CallOptions & { prefix?: boolean | undefined; rangeEnd?: Key | undefined }): Promise<HeaderResponse>;
  /** @deprecated Use one options object: `revokePermission(role, key, { rangeEnd, signal })`. */
  revokePermission(role: string, key: Key, rangeEnd: Key | undefined, options?: CallOptions): Promise<HeaderResponse>;
  revokePermission(role: string, key: Key, options?: Key | CallOptions, legacyCall?: CallOptions): Promise<HeaderResponse> {
    const { request, call } = splitReadOptions(key, namedOption<CallOptions & { rangeEnd?: Key | undefined }>("rangeEnd", options, legacyCall));
    return this.client.rpc("Auth", "RoleRevokePermission", { ...request, role }, call);
  }
}

/** Maintenance of the member that the client is connected to, as `client.maintenance`. */
export class MaintenanceClient {
  constructor(private readonly client: EtcdClient) {}

  /** Reads the version, the leader, and the size of the database. */
  async status(options?: CallOptions): Promise<MaintenanceStatus> {
    const result = await this.client.rpc<MaintenanceStatus>("Maintenance", "Status", {}, options, true);
    return { ...result, leader: result.leader ?? "0", isLearner: result.isLearner ?? false, errors: result.errors ?? [],
      downgradeInfo: { enabled: result.downgradeInfo?.enabled ?? false, targetVersion: result.downgradeInfo?.targetVersion ?? "" } };
  }

  /** Lists the active alarms, such as `NOSPACE` when the storage quota is used up. */
  async alarms(options?: CallOptions): Promise<HeaderResponse & { alarms: Array<{ memberID: Int64Text; alarm: string }> }> {
    const result = await this.client.rpc<HeaderResponse & { alarms: Array<{ memberID: Int64Text; alarm: string }> }>("Maintenance", "Alarm", { action: "GET" }, options, true);
    return { ...result, alarms: result.alarms ?? [] };
  }

  /** Raises or clears an alarm. Clear `NOSPACE` after freeing space, because etcd rejects writes until then. */
  alarm(action: "ACTIVATE" | "DEACTIVATE", memberID: Int64, alarm: "NOSPACE" | "CORRUPT",
    options?: CallOptions): Promise<HeaderResponse> {
    return this.client.rpc("Maintenance", "Alarm", { action, memberID, alarm }, options);
  }

  /** Returns free space of the database file to the file system. The member does not answer in the meantime. */
  defragment(options?: CallOptions): Promise<Partial<HeaderResponse>> {
    return this.client.rpc("Maintenance", "Defragment", {}, options);
  }

  /** Computes a hash of the stored data, for comparing members. */
  async hash(revision: Int64 = "0", options?: CallOptions): Promise<HeaderResponse & {
    hash: number; compact_revision: Int64Text; hash_revision: Int64Text;
  }> {
    const result = await this.client.rpc<HeaderResponse & { hash: number; compact_revision: Int64Text; hash_revision: Int64Text }>("Maintenance", "HashKV", { revision }, options, true);
    return { ...result, hash: result.hash ?? 0, compact_revision: result.compact_revision ?? "0", hash_revision: result.hash_revision ?? "0" };
  }

  /** Makes another member the leader. Connect to the current leader for this call. */
  moveLeader(targetID: Int64, options?: CallOptions): Promise<Partial<HeaderResponse>> {
    return this.client.rpc("Maintenance", "MoveLeader", { targetID }, options);
  }

  /** Prepares the cluster for an older etcd version. */
  downgrade(action: "VALIDATE" | "ENABLE" | "CANCEL", version = "", options?: CallOptions): Promise<HeaderResponse & { version: string }> {
    return this.client.rpc("Maintenance", "Downgrade", { action, version }, options);
  }

  /** Streams a backup of the store. `restoreSnapshot` and etcdutl can read it. */
  snapshot(options?: CallOptions): AsyncGenerator<SnapshotChunk> {
    return this.client.readStream("Maintenance", "Snapshot", {}, options);
  }
}
