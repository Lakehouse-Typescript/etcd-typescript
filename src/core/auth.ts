import { randomInt } from "node:crypto";
import { createRequire } from "node:module";
import * as bcryptjs from "bcryptjs";
import { EtcdError, RpcCode } from "./errors.js";

type Bcrypt = Pick<typeof bcryptjs, "compare" | "hash" | "hashSync">;
const require = createRequire(import.meta.url);
let bcrypt: Bcrypt = bcryptjs;
try { bcrypt = require("bcrypt") as Bcrypt; } catch { /* Use the portable implementation. */ }
const { compare, hash, hashSync } = bcrypt;

export interface Permission { permType: number; key: Buffer; range_end?: Buffer }
interface User { password: string; noPassword: boolean; roles: string[] }
interface Role { permissions: Permission[] }
export interface AuthIdentity { name: string; revision: string }
export interface AuthSnapshot {
  enabled: boolean;
  revision: string;
  users: Array<[string, User]>;
  roles: Array<[string, Role]>;
}

export type AuthCommand =
  | { kind: "enable" | "disable" }
  | { kind: "userAdd"; name: string; password?: string; encodedPassword?: string; legacyPassword?: string; noPassword: boolean }
  | { kind: "userDelete"; name: string }
  | { kind: "userChangePassword"; name: string; password?: string; encodedPassword?: string; legacyPassword?: string }
  | { kind: "userGrantRole"; user: string; role: string }
  | { kind: "userRevokeRole"; name: string; role: string }
  | { kind: "roleAdd"; name: string }
  | { kind: "roleDelete"; role: string }
  | { kind: "roleGrantPermission"; name: string; permission: Permission }
  | { kind: "roleRevokePermission"; role: string; key: Buffer; range_end?: Buffer };

function fail(message: string, code: number = RpcCode.FailedPrecondition): never {
  const errors: Record<string, [number, string]> = {
    "user not found": [RpcCode.FailedPrecondition, "user name not found"],
    "role not found": [RpcCode.FailedPrecondition, "role name not found"],
    "user already exists": [RpcCode.FailedPrecondition, "user name already exists"],
    "role already exists": [RpcCode.FailedPrecondition, "role name already exists"],
    "user name is empty": [RpcCode.InvalidArgument, "user name is empty"],
    "permission denied": [RpcCode.PermissionDenied, "permission denied"],
    "invalid auth management": [RpcCode.InvalidArgument, "invalid auth management"],
    "revision in header is old": [RpcCode.InvalidArgument, "revision of auth store is old"],
  };
  const [status, detail] = errors[message] ?? [code, message];
  throw new EtcdError(status, `etcdserver: ${detail}`);
}

function sameRange(a: { key: Uint8Array; range_end?: Uint8Array }, b: { key: Uint8Array; range_end?: Uint8Array }): boolean {
  return Buffer.compare(a.key, b.key) === 0 && Buffer.compare(a.range_end ?? Buffer.alloc(0), b.range_end ?? Buffer.alloc(0)) === 0;
}

function copyPermission(permission: Permission): Permission {
  return { ...permission, key: Buffer.from(permission.key),
    ...(permission.range_end ? { range_end: Buffer.from(permission.range_end) } : {}) };
}

function openEnd(end?: Uint8Array): boolean { return end?.length === 1 && end[0] === 0; }
function validRange(key: Uint8Array, end?: Uint8Array): boolean {
  return key.length > 0 && (!end?.length || openEnd(end) || Buffer.compare(key, end) < 0);
}

export async function passwordHash(password: string, cost = 10): Promise<string> {
  if (Buffer.byteLength(password) > 72) throw new EtcdError(RpcCode.Unknown, "bcrypt: password length exceeds 72 bytes");
  return hash(password, cost);
}

export function decodePasswordHash(encoded: string): string {
  const value = encoded.replace(/[\r\n]/g, "");
  if (!/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(value)) {
    throw new EtcdError(RpcCode.Unknown, "auth: authentication failed, password was given for no password user");
  }
  return Buffer.from(value, "base64").toString("latin1");
}

export class AuthStore {
  private users = new Map<string, User>();
  private roles = new Map<string, Role>();
  private active = false;
  private version = 1n;

  constructor(private readonly bcryptCost = 10) {}

  private selectPassword(command: { password?: string; encodedPassword?: string; legacyPassword?: string }): string {
    if (command.legacyPassword && !command.encodedPassword) {
      if (Buffer.byteLength(command.legacyPassword) > 72) throw new EtcdError(RpcCode.Unknown, "bcrypt: password length exceeds 72 bytes");
      return hashSync(command.legacyPassword, this.bcryptCost);
    }
    return command.encodedPassword === undefined ? command.password ?? "" : decodePasswordHash(command.encodedPassword);
  }

  get enabled(): boolean { return this.active; }
  get revision(): string { return this.version.toString(); }
  canIssueToken(name: string): boolean {
    const user = this.users.get(name);
    return this.active && Boolean(user && !user.noPassword);
  }

  private user(name: string): User {
    const user = this.users.get(name);
    if (!user) fail("user not found", RpcCode.NotFound);
    return user;
  }

  private role(name: string): Role {
    const role = this.roles.get(name);
    if (!role) fail("role not found", RpcCode.NotFound);
    return role;
  }

  apply(command: AuthCommand): void {
    switch (command.kind) {
      case "enable": {
        if (this.active) return;
        const root = this.users.get("root");
        if (!root) fail("root user does not exist");
        if (!root.roles.includes("root")) fail("root user does not have root role");
        this.active = true;
        return;
      }
      case "disable":
        if (!this.active) return;
        this.active = false;
        break;
      case "userAdd":
        if (!command.name) fail("user name is empty", RpcCode.InvalidArgument);
        if (this.users.has(command.name)) fail("user already exists", RpcCode.AlreadyExists);
        this.users.set(command.name, { password: command.noPassword ? "" : this.selectPassword(command), noPassword: command.noPassword, roles: [] });
        break;
      case "userDelete":
        if (this.active && command.name === "root") fail("invalid auth management");
        this.user(command.name);
        this.users.delete(command.name);
        break;
      case "userChangePassword": {
        const user = this.user(command.name);
        if (!user.noPassword) user.password = this.selectPassword(command);
        break;
      }
      case "userGrantRole": {
        const user = this.user(command.user);
        if (command.role !== "root") this.role(command.role);
        if (user.roles.includes(command.role)) return;
        user.roles.push(command.role);
        user.roles.sort();
        break;
      }
      case "userRevokeRole": {
        if (this.active && command.name === "root" && command.role === "root") fail("invalid auth management");
        const user = this.user(command.name);
        if (!user.roles.includes(command.role)) fail("role is not granted to the user");
        user.roles = user.roles.filter((role) => role !== command.role);
        break;
      }
      case "roleAdd":
        if (!command.name) fail("role name is empty", RpcCode.InvalidArgument);
        if (this.roles.has(command.name)) fail("role already exists", RpcCode.AlreadyExists);
        this.roles.set(command.name, { permissions: [] });
        break;
      case "roleDelete":
        if (this.active && command.role === "root") fail("invalid auth management");
        this.role(command.role);
        this.roles.delete(command.role);
        for (const user of this.users.values()) user.roles = user.roles.filter((role) => role !== command.role);
        break;
      case "roleGrantPermission": {
        const p = command.permission;
        if (!validRange(p.key, p.range_end) || ![0, 1, 2].includes(p.permType)) fail("invalid auth management");
        const role = this.role(command.name);
        const first = role.permissions.find((old) => Buffer.compare(old.key, p.key) >= 0);
        if (first && sameRange(first, p)) first.permType = p.permType;
        else {
          role.permissions.push({ permType: p.permType, key: Buffer.from(p.key), ...(p.range_end ? { range_end: Buffer.from(p.range_end) } : {}) });
          role.permissions.sort((a, b) => Buffer.compare(a.key, b.key));
        }
        break;
      }
      case "roleRevokePermission": {
        const role = this.role(command.role);
        const remaining = role.permissions.filter((p) => !sameRange(p, command));
        if (remaining.length === role.permissions.length) fail("permission is not granted to the role");
        role.permissions = remaining;
        break;
      }
    }
    this.version++;
  }

  async authenticate(name: string, password: string): Promise<AuthIdentity> {
    if (!this.active) fail("authentication is not enabled");
    const user = this.users.get(name);
    const revision = this.revision;
    if (!user || user.noPassword || !await compare(password, user.password).catch(() => false)) {
      fail("authentication failed, invalid user ID or password", RpcCode.InvalidArgument);
    }
    return { name, revision };
  }

  requireIdentity(identity?: AuthIdentity): AuthIdentity {
    if (!identity?.name) fail("user name is empty", RpcCode.Unauthenticated);
    if (BigInt(identity.revision) < this.version) fail("revision in header is old", RpcCode.InvalidArgument);
    if (!this.users.has(identity.name)) fail("permission denied", RpcCode.PermissionDenied);
    return identity;
  }

  requireAdmin(identity?: AuthIdentity): void {
    if (!this.active) return;
    const user = this.requireIdentity(identity);
    if (!this.user(user.name).roles.includes("root")) fail("permission denied", RpcCode.PermissionDenied);
  }

  requireRange(identity: AuthIdentity | undefined, key: Uint8Array, end: Uint8Array | undefined, write: boolean): void {
    if (!this.active) return;
    const authenticated = this.requireIdentity(identity);
    const user = this.user(authenticated.name);
    if (user.roles.includes("root")) return;
    const permissions = user.roles.flatMap((name) => this.roles.get(name)?.permissions ?? [])
      .filter((p) => p.permType === 2 || p.permType === (write ? 1 : 0));
    const intervals = permissions.map((p) => ({
      start: p.key, end: openEnd(p.range_end) ? undefined : p.range_end?.length ? p.range_end : Buffer.concat([p.key, Buffer.from([0])]),
    })).sort((a, b) => Buffer.compare(a.start, b.start));
    const targetEnd = openEnd(end) ? undefined : end?.length ? end : Buffer.concat([Buffer.from(key), Buffer.from([0])]);
    let cursor: Uint8Array = key;
    for (const interval of intervals) {
      if (Buffer.compare(interval.start, cursor) > 0) break;
      if (interval.end === undefined) return;
      if (Buffer.compare(interval.end, cursor) <= 0) continue;
      cursor = interval.end;
      if (targetEnd !== undefined && Buffer.compare(cursor, targetEnd) >= 0) return;
    }
    fail("permission denied", RpcCode.PermissionDenied);
  }

  userRoles(name: string): string[] { return [...this.user(name).roles]; }
  rolePermissions(name: string): Permission[] {
    const role = this.role(name);
    if (name === "root") return [{ permType: 2, key: Buffer.alloc(0), range_end: Buffer.from([0]) }];
    return role.permissions.map(copyPermission);
  }
  userNames(): string[] { return [...this.users.keys()].sort(); }
  roleNames(): string[] { return [...this.roles.keys()].sort(); }

  snapshot(): AuthSnapshot {
    return {
      enabled: this.active, revision: this.revision,
      users: [...this.users].map(([name, user]) => [name, { ...user, roles: [...user.roles] }]),
      roles: [...this.roles].map(([name, role]) => [name, { permissions: role.permissions.map(copyPermission) }]),
    };
  }

  restore(snapshot: AuthSnapshot): void {
    this.active = snapshot.enabled;
    this.version = BigInt(snapshot.revision);
    this.users = new Map(snapshot.users.map(([name, user]) => [name, { ...user, roles: [...user.roles] }]));
    this.roles = new Map(snapshot.roles.map(([name, role]) => [name, {
      permissions: role.permissions.map((p) => ({ ...p, key: Buffer.from(p.key), ...(p.range_end ? { range_end: Buffer.from(p.range_end) } : {}) })),
    }]));
  }
}

export class SimpleTokenStore {
  private tokens = new Map<string, { name: string; expires: number }>();
  private cleanup: NodeJS.Timeout | undefined;
  constructor(private readonly lifetimeMs = 300_000) {}

  private scheduleCleanup(): void {
    if (this.cleanup || !this.tokens.size) return;
    this.cleanup = setTimeout(() => {
      this.cleanup = undefined;
      const now = Date.now();
      for (const [token, record] of this.tokens) if (record.expires <= now) this.tokens.delete(token);
      this.scheduleCleanup();
    }, Math.max(1, Math.min(this.lifetimeMs, 60_000)));
    this.cleanup.unref();
  }

  prefix(): string {
    const letters = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    return Array.from({ length: 16 }, () => letters[randomInt(letters.length)]).join("");
  }
  index(token: string): number | undefined {
    const match = /^[^.]+\.(\d+)$/.exec(token);
    if (!match) return undefined;
    const index = Number(match[1]);
    return Number.isSafeInteger(index) && index > 0 ? index : undefined;
  }
  assign(name: string, prefix: string, index: number, auth: AuthStore): string {
    if (!auth.canIssueToken(name) || !prefix || prefix.includes(".")) fail("authentication failed, invalid user ID or password", RpcCode.InvalidArgument);
    const token = `${prefix}.${index}`;
    this.tokens.set(token, { name, expires: Date.now() + this.lifetimeMs });
    this.scheduleCleanup();
    return token;
  }
  verify(token: string, revision: string, now = Date.now()): AuthIdentity {
    const record = this.tokens.get(token);
    if (!record || record.expires <= now) { this.tokens.delete(token); return fail("invalid auth token", RpcCode.Unauthenticated); }
    record.expires = now + this.lifetimeMs;
    return { name: record.name, revision };
  }
  invalidateUser(name: string): void { for (const [token, record] of this.tokens) if (record.name === name) this.tokens.delete(token); }
  clear(): void {
    this.tokens.clear();
    if (this.cleanup) clearTimeout(this.cleanup);
    this.cleanup = undefined;
  }
}
