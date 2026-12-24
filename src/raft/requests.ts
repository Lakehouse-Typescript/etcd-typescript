import type { AuthCommand, AuthIdentity, Permission } from "../core/auth.js";
import type { RangeRequest, RequestOp, PutRequest, DeleteRequest, TxnRequest } from "../core/messages.js";
import type { Command, Entry } from "../core/state.js";
import { decodeMessage, encodeMessage } from "../protocol/schema.js";
import { encodeBytes, encodeVarints, readFields, wireBytes, wireNumber } from "../protocol/wire.js";

type DecodedBody = { kind: "entry"; entry: Entry } | { kind: "announce"; memberId: string; name: string; clientUrls: string[] } |
  { kind: "authenticate"; name: string; prefix: string } |
  { kind: "checkpoint"; checkpoints: Array<{ id: string; remaining: string }> } | { kind: "noop" };
export type DecodedRequest = DecodedBody & { id: string };

const names: Record<number, string> = {
  3: "RangeRequest", 4: "PutRequest", 5: "DeleteRangeRequest", 6: "TxnRequest", 7: "CompactionRequest",
  8: "LeaseGrantRequest", 9: "LeaseRevokeRequest", 10: "AlarmRequest", 11: "LeaseCheckpointRequest",
  1000: "AuthEnableRequest", 1011: "AuthDisableRequest", 1100: "AuthUserAddRequest", 1101: "AuthUserDeleteRequest",
  1103: "AuthUserChangePasswordRequest", 1104: "AuthUserGrantRoleRequest", 1105: "AuthUserRevokeRoleRequest",
  1200: "AuthRoleAddRequest", 1201: "AuthRoleDeleteRequest", 1203: "AuthRoleGrantPermissionRequest",
  1204: "AuthRoleRevokePermissionRequest",
};

function authRequest(command: AuthCommand): [number, Record<string, unknown>] {
  switch (command.kind) {
    case "enable": return [1000, {}];
    case "disable": return [1011, {}];
    case "userAdd": return [1100, { name: command.name, password: command.legacyPassword ?? "", hashedPassword: command.encodedPassword ?? Buffer.from(command.password ?? "", "latin1").toString("base64"), options: { no_password: command.noPassword } }];
    case "userDelete": return [1101, { name: command.name }];
    case "userChangePassword": return [1103, { name: command.name, password: command.legacyPassword ?? "", hashedPassword: command.encodedPassword ?? Buffer.from(command.password ?? "", "latin1").toString("base64") }];
    case "userGrantRole": return [1104, { user: command.user, role: command.role }];
    case "userRevokeRole": return [1105, { name: command.name, role: command.role }];
    case "roleAdd": return [1200, { name: command.name }];
    case "roleDelete": return [1201, { role: command.role }];
    case "roleGrantPermission": return [1203, { name: command.name, perm: command.permission }];
    case "roleRevokePermission": return [1204, { role: command.role, key: command.key, range_end: command.range_end }];
  }
}

/** The part of a request after its header. The header has the ID and the user of the request. */
export function encodeRequestBody({ command }: Entry): Buffer {
  let field: number, body: Record<string, unknown>;
  if (command.kind === "downgrade" || command.kind === "clusterVersion") {
    const version = command.version ? encodeBytes(command.kind === "downgrade" ? 2 : 1, Buffer.from(command.version)) : Buffer.alloc(0);
    const enabled = command.kind === "downgrade" && command.enabled ? encodeVarints([[1, 1n]]) : Buffer.alloc(0);
    return encodeBytes(command.kind === "downgrade" ? 1302 : 1300, Buffer.concat([enabled, version]));
  }
  switch (command.kind) {
    case "range": field = 3; body = command.request as object as Record<string, unknown>; break;
    case "put": field = 4; body = command.request as object as Record<string, unknown>; break;
    case "delete": field = 5; body = command.request as object as Record<string, unknown>; break;
    case "txn": field = 6; body = command.request as object as Record<string, unknown>; break;
    case "compact": field = 7; body = { revision: command.revision }; break;
    case "leaseGrant": field = 8; body = { ID: command.id, TTL: command.ttl }; break;
    case "leaseRevoke": case "leaseExpire": field = 9; body = { ID: command.id }; break;
    case "alarm": field = 10; body = { action: command.action, memberID: command.memberId, alarm: command.alarm }; break;
    case "auth": [field, body] = authRequest(command.command); break;
    case "barrier": return Buffer.alloc(0);
    case "leaseRenew": throw new Error("Lease renewal is handled by the leader");
  }
  return encodeBytes(field, encodeMessage("etcdserverpb." + names[field]!, body));
}

export function encodeRequestHeader({ command: { kind }, identity }: Entry, id: string): Buffer {
  const user = kind === "downgrade" || kind === "clusterVersion" ? undefined : identity;
  return encodeBytes(100, Buffer.concat([encodeVarints([[1, BigInt(id)], [3, BigInt(user?.revision ?? "0")]]),
    ...(user?.name ? [encodeBytes(2, Buffer.from(user.name))] : [])]));
}

export function encodeInternalRequest(entry: Entry, id = "0", body = encodeRequestBody(entry)): Buffer {
  return body.length ? Buffer.concat([encodeRequestHeader(entry, id), body]) : body;
}

function range(r: Record<string, any>): RangeRequest { return { ...r, key: Buffer.from(r.key ?? []) }; }
function put(r: Record<string, any>): PutRequest { return { ...r, key: Buffer.from(r.key ?? []), value: Buffer.from(r.value ?? []) }; }
function del(r: Record<string, any>): DeleteRequest { return { ...r, key: Buffer.from(r.key ?? []) }; }
function txn(r: Record<string, any>): TxnRequest {
  const ops = (values: Record<string, any>[] = []) => values.map((op) => ({
    ...(op.request_range ? { request_range: range(op.request_range) } : {}),
    ...(op.request_put ? { request_put: put(op.request_put) } : {}),
    ...(op.request_delete_range ? { request_delete_range: del(op.request_delete_range) } : {}),
    ...(op.request_txn ? { request_txn: txn(op.request_txn) } : {}),
  }) as object as RequestOp);
  return { compare: (r.compare ?? []).map((c: Record<string, any>) => ({ ...c, key: Buffer.from(c.key ?? []) })),
    success: ops(r.success), failure: ops(r.failure) };
}
function permission(p: Record<string, any>): Permission {
  const type = typeof p.permType === "string" ? ["READ", "WRITE", "READWRITE"].indexOf(p.permType) : p.permType ?? 0;
  if (type < 0 || type > 2) throw new Error("Invalid etcd permission");
  return { permType: type, key: Buffer.from(p.key ?? []), ...(p.range_end ? { range_end: Buffer.from(p.range_end) } : {}) };
}
function authCommand(field: number, r: Record<string, any>): AuthCommand {
  switch (field) {
    case 1000: return { kind: "enable" };
    case 1011: return { kind: "disable" };
    case 1100: return { kind: "userAdd", name: r.name ?? "", encodedPassword: r.hashedPassword ?? "", legacyPassword: r.password ?? "", noPassword: r.options?.no_password ?? false };
    case 1101: return { kind: "userDelete", name: r.name ?? "" };
    case 1103: return { kind: "userChangePassword", name: r.name ?? "", encodedPassword: r.hashedPassword ?? "", legacyPassword: r.password ?? "" };
    case 1104: return { kind: "userGrantRole", user: r.user ?? "", role: r.role ?? "" };
    case 1105: return { kind: "userRevokeRole", name: r.name ?? "", role: r.role ?? "" };
    case 1200: return { kind: "roleAdd", name: r.name ?? "" };
    case 1201: return { kind: "roleDelete", role: r.role ?? "" };
    case 1203: return { kind: "roleGrantPermission", name: r.name ?? "", permission: permission(r.perm ?? {}) };
    case 1204: return { kind: "roleRevokePermission", role: r.role ?? "", key: Buffer.from(r.key ?? []),
      ...(r.range_end ? { range_end: Buffer.from(r.range_end) } : {}) };
    default: throw new Error("Unknown etcd authentication request");
  }
}

export function encodeAnnouncement(id: string, name: string, urls: string[], requestId = "0"): Buffer {
  const attrs = Buffer.concat([...(name ? [encodeBytes(1, Buffer.from(name))] : []), ...urls.map((url) => encodeBytes(2, Buffer.from(url)))]);
  const body = Buffer.concat([encodeVarints([[1, BigInt(id)]]), encodeBytes(2, attrs)]);
  return Buffer.concat([encodeBytes(100, encodeVarints([[1, BigInt(requestId)]])), encodeBytes(1301, body)]);
}

export function encodeAuthentication(name: string, prefix: string, id = "0"): Buffer {
  const body = Buffer.concat([encodeBytes(1, Buffer.from(name)), encodeBytes(3, Buffer.from(prefix))]);
  return Buffer.concat([encodeBytes(100, encodeVarints([[1, BigInt(id)]])), encodeBytes(1012, body)]);
}

export function encodeLeaseCheckpoint(checkpoints: Array<{ id: string; remaining: string }>, id: string): Buffer {
  const body = { checkpoints: checkpoints.map((c) => ({ ID: c.id, remaining_TTL: c.remaining })) };
  return Buffer.concat([encodeBytes(100, encodeVarints([[1, BigInt(id)]])),
    encodeBytes(11, encodeMessage("etcdserverpb.LeaseCheckpointRequest", body))]);
}

export function decodeInternalRequest(bytes: Buffer, now = Date.now()): DecodedRequest {
  if (!bytes.length) return { kind: "noop", id: "0" };
  const fields = readFields(bytes), header = readFields(wireBytes(fields, 100));
  const id = (wireNumber(header, 1) || wireNumber(fields, 1)).toString();
  const username = wireBytes(header, 2).toString(), revision = wireNumber(header, 3).toString();
  const identity: AuthIdentity | undefined = username ? { name: username, revision } : undefined;
  const wrap = (command: Command): DecodedRequest => ({ kind: "entry", id, entry: { command, ...(identity ? { identity } : {}) } });
  const bodyField = [...fields.keys()].find((field) => field !== 1 && field !== 100);
  if (bodyField === undefined) throw new Error("Empty etcd request");
  if (bodyField === 1012) {
    const body = readFields(wireBytes(fields, bodyField));
    return { kind: "authenticate", id, name: wireBytes(body, 1).toString(), prefix: wireBytes(body, 3).toString() };
  }
  if (bodyField === 1013) return { kind: "noop", id };
  if (bodyField === 1300 || bodyField === 1302) {
    const body = readFields(wireBytes(fields, bodyField));
    return wrap(bodyField === 1300 ? { kind: "clusterVersion", version: wireBytes(body, 1).toString() }
      : { kind: "downgrade", enabled: wireNumber(body, 1) !== 0n, version: wireBytes(body, 2).toString() });
  }
  if (bodyField === 1301) {
    const body = readFields(wireBytes(fields, bodyField)), attrs = readFields(wireBytes(body, 2));
    const urls = (attrs.get(2) ?? []).map((url) => { if (!Buffer.isBuffer(url)) throw new Error("Invalid member URL"); return url.toString(); });
    return { kind: "announce", id, memberId: wireNumber(body, 1).toString(), name: wireBytes(attrs, 1).toString(), clientUrls: urls };
  }
  const name = names[bodyField];
  if (!name) throw new Error("Unknown etcd request field " + bodyField);
  const body = decodeMessage("etcdserverpb." + name, wireBytes(fields, bodyField));
  switch (bodyField) {
    case 3: return wrap({ kind: "range", request: range(body) });
    case 4: return wrap({ kind: "put", request: put(body) });
    case 5: return wrap({ kind: "delete", request: del(body) });
    case 6: return wrap({ kind: "txn", request: txn(body) });
    case 7: return wrap({ kind: "compact", revision: body.revision ?? "0" });
    case 8: return wrap({ kind: "leaseGrant", id: body.ID ?? "0", ttl: body.TTL ?? "0", now: String(now) });
    case 9: return wrap({ kind: "leaseRevoke", id: body.ID ?? "0" });
    case 10: {
      const action = typeof body.action === "string" ? body.action : ["GET", "ACTIVATE", "DEACTIVATE"][body.action ?? 0];
      if (action !== "ACTIVATE" && action !== "DEACTIVATE") return { kind: "noop", id };
      const alarm = typeof body.alarm === "string" ? body.alarm : ["NONE", "NOSPACE", "CORRUPT"][body.alarm ?? 0];
      if (alarm !== "NOSPACE" && alarm !== "CORRUPT") throw new Error("Invalid etcd alarm");
      return wrap({ kind: "alarm", action, alarm, memberId: body.memberID ?? "0" });
    }
    case 11: return { kind: "checkpoint", id, checkpoints: (body.checkpoints ?? []).map((c: Record<string, any>) =>
      ({ id: c.ID ?? "0", remaining: c.remaining_TTL ?? "0" })) };
    default: return wrap({ kind: "auth", command: authCommand(bodyField, body) });
  }
}
