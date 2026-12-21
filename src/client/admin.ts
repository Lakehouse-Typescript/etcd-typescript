import type { Header, Int64 } from "../core/messages.js";
import { bytes, type EtcdClient, type Key } from "./client.js";
import type { CallOptions } from "./transport.js";

export interface Member {
  ID: string;
  name?: string;
  peerURLs: string[];
  clientURLs: string[];
  isLearner?: boolean;
}

export interface Permission {
  permType: "READ" | "WRITE" | "READWRITE" | number;
  key: Uint8Array;
  range_end?: Uint8Array;
}

export interface MaintenanceStatus {
  header: Header;
  version: string;
  leader: string;
  raftIndex: string;
  raftTerm: string;
  raftAppliedIndex: string;
  dbSize: string;
  dbSizeInUse: string;
  dbSizeQuota: string;
  downgradeInfo: { enabled: boolean; targetVersion: string };
  isLearner: boolean;
  errors: string[];
  storageVersion?: string;
}

export interface SnapshotChunk {
  header?: Header;
  blob: Buffer;
  remaining_bytes?: string;
  version?: string;
}

type Response = { header: Header };
type Members = Response & { members: Member[] };

function normalizeMember(member: Member): Member {
  return { ...member, ID: member.ID ?? "0", peerURLs: member.peerURLs ?? [],
    clientURLs: member.clientURLs ?? [], isLearner: member.isLearner ?? false };
}

function normalizeMembers<T extends Members>(result: T): T {
  return { ...result, members: (result.members ?? []).map(normalizeMember) };
}

export class ClusterClient {
  constructor(private readonly client: EtcdClient) {}

  async list(linearizable = true, options?: CallOptions): Promise<Members> {
    return normalizeMembers(await this.client.rpc("Cluster", "MemberList", { linearizable }, options, true));
  }

  async add(peerURLs: readonly string[], isLearner = false, options?: CallOptions): Promise<Members & { member: Member }> {
    const result = await this.client.rpc<Members & { member: Member }>("Cluster", "MemberAdd", { peerURLs, isLearner }, options);
    return { ...normalizeMembers(result), member: normalizeMember(result.member) };
  }

  async remove(ID: Int64, options?: CallOptions): Promise<Members> {
    return normalizeMembers(await this.client.rpc("Cluster", "MemberRemove", { ID }, options));
  }

  async update(ID: Int64, peerURLs: readonly string[], options?: CallOptions): Promise<Members> {
    return normalizeMembers(await this.client.rpc("Cluster", "MemberUpdate", { ID, peerURLs }, options));
  }

  async promote(ID: Int64, options?: CallOptions): Promise<Members> {
    return normalizeMembers(await this.client.rpc("Cluster", "MemberPromote", { ID }, options));
  }
}

export class AuthClient {
  constructor(private readonly client: EtcdClient) {}

  async status(options?: CallOptions): Promise<Response & { enabled: boolean; authRevision: string }> {
    const result = await this.client.rpc<Response & { enabled: boolean; authRevision: string }>("Auth", "AuthStatus", {}, options, true);
    return { ...result, enabled: result.enabled ?? false, authRevision: result.authRevision ?? "0" };
  }

  authenticate(name: string, password: string, options?: CallOptions): Promise<Response & { token: string }> {
    return this.client.rpc("Auth", "Authenticate", { name, password }, options);
  }

  enable(options?: CallOptions): Promise<Response> { return this.client.rpc("Auth", "AuthEnable", {}, options); }
  disable(options?: CallOptions): Promise<Response> { return this.client.rpc("Auth", "AuthDisable", {}, options); }

  addUser(name: string, password: string, noPassword = false, options?: CallOptions): Promise<Response> {
    return this.client.rpc("Auth", "UserAdd", { name, password, options: { no_password: noPassword } }, options);
  }

  async getUser(name: string, options?: CallOptions): Promise<Response & { roles: string[] }> {
    const result = await this.client.rpc<Response & { roles: string[] }>("Auth", "UserGet", { name }, options, true);
    return { ...result, roles: result.roles ?? [] };
  }

  async listUsers(options?: CallOptions): Promise<Response & { users: string[] }> {
    const result = await this.client.rpc<Response & { users: string[] }>("Auth", "UserList", {}, options, true);
    return { ...result, users: result.users ?? [] };
  }

  deleteUser(name: string, options?: CallOptions): Promise<Response> {
    return this.client.rpc("Auth", "UserDelete", { name }, options);
  }

  changePassword(name: string, password: string, options?: CallOptions): Promise<Response> {
    return this.client.rpc("Auth", "UserChangePassword", { name, password }, options);
  }

  grantRole(user: string, role: string, options?: CallOptions): Promise<Response> {
    return this.client.rpc("Auth", "UserGrantRole", { user, role }, options);
  }

  revokeRole(name: string, role: string, options?: CallOptions): Promise<Response> {
    return this.client.rpc("Auth", "UserRevokeRole", { name, role }, options);
  }

  addRole(name: string, options?: CallOptions): Promise<Response> {
    return this.client.rpc("Auth", "RoleAdd", { name }, options);
  }

  async getRole(role: string, options?: CallOptions): Promise<Response & { perm: Permission[] }> {
    const result = await this.client.rpc<Response & { perm: Permission[] }>("Auth", "RoleGet", { role }, options, true);
    return { ...result, perm: result.perm ?? [] };
  }

  async listRoles(options?: CallOptions): Promise<Response & { roles: string[] }> {
    const result = await this.client.rpc<Response & { roles: string[] }>("Auth", "RoleList", {}, options, true);
    return { ...result, roles: result.roles ?? [] };
  }

  deleteRole(role: string, options?: CallOptions): Promise<Response> {
    return this.client.rpc("Auth", "RoleDelete", { role }, options);
  }

  grantPermission(name: string, perm: Permission, options?: CallOptions): Promise<Response> {
    return this.client.rpc("Auth", "RoleGrantPermission", { name, perm }, options);
  }

  revokePermission(role: string, key: Key, rangeEnd?: Key, options?: CallOptions): Promise<Response> {
    return this.client.rpc("Auth", "RoleRevokePermission", {
      role, key: bytes(key), ...(rangeEnd === undefined ? {} : { range_end: bytes(rangeEnd) }),
    }, options);
  }
}

export class MaintenanceClient {
  constructor(private readonly client: EtcdClient) {}

  async status(options?: CallOptions): Promise<MaintenanceStatus> {
    const result = await this.client.rpc<MaintenanceStatus>("Maintenance", "Status", {}, options, true);
    return { ...result, leader: result.leader ?? "0", isLearner: result.isLearner ?? false, errors: result.errors ?? [],
      downgradeInfo: { enabled: result.downgradeInfo?.enabled ?? false, targetVersion: result.downgradeInfo?.targetVersion ?? "" } };
  }

  async alarms(options?: CallOptions): Promise<Response & { alarms: Array<{ memberID: string; alarm: string }> }> {
    const result = await this.client.rpc<Response & { alarms: Array<{ memberID: string; alarm: string }> }>("Maintenance", "Alarm", { action: "GET" }, options, true);
    return { ...result, alarms: result.alarms ?? [] };
  }

  alarm(action: "ACTIVATE" | "DEACTIVATE", memberID: Int64, alarm: "NOSPACE" | "CORRUPT",
    options?: CallOptions): Promise<Response> {
    return this.client.rpc("Maintenance", "Alarm", { action, memberID, alarm }, options);
  }

  defragment(options?: CallOptions): Promise<Partial<Response>> {
    return this.client.rpc("Maintenance", "Defragment", {}, options);
  }

  async hash(revision: Int64 = "0", options?: CallOptions): Promise<Response & {
    hash: number; compact_revision: string; hash_revision: string;
  }> {
    const result = await this.client.rpc<Response & { hash: number; compact_revision: string; hash_revision: string }>("Maintenance", "HashKV", { revision }, options, true);
    return { ...result, hash: result.hash ?? 0, compact_revision: result.compact_revision ?? "0", hash_revision: result.hash_revision ?? "0" };
  }

  moveLeader(targetID: Int64, options?: CallOptions): Promise<Partial<Response>> {
    return this.client.rpc("Maintenance", "MoveLeader", { targetID }, options);
  }

  downgrade(action: "VALIDATE" | "ENABLE" | "CANCEL", version = "", options?: CallOptions): Promise<Response & { version: string }> {
    return this.client.rpc("Maintenance", "Downgrade", { action, version }, options);
  }

  snapshot(options?: CallOptions): AsyncGenerator<SnapshotChunk> {
    return this.client.readStream("Maintenance", "Snapshot", {}, options);
  }
}
