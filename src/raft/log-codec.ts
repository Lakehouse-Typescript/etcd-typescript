import { randomFillSync } from "node:crypto";
import type { AuthIdentity } from "../core/auth.js";
import { EtcdError, RpcCode } from "../core/errors.js";
import { decodeConfChange, encodeConfChange, type RaftWireEntry } from "./codec.js";
import { decodeInternalRequest, encodeAnnouncement, encodeAuthentication, encodeInternalRequest, encodeLeaseCheckpoint } from "./requests.js";
import type { Configuration, LogEntry, LogValue, Member } from "./types.js";

const randomPool = Buffer.alloc(4096);
let randomOffset = randomPool.length;

function requestId(): string {
  if (randomOffset === randomPool.length) { randomFillSync(randomPool); randomOffset = 0; }
  const id = randomPool.readBigUInt64BE(randomOffset) & ((1n << 63n) - 1n);
  randomOffset += 8;
  return (id || 1n).toString();
}

export function memberContext(member: Member, promote = false): Buffer {
  const id = BigInt(member.id).toString();
  const attrs = JSON.stringify({ peerURLs: member.peerUrls, ...(member.learner ? { isLearner: true } : {}),
    ...(member.name ? { name: member.name } : {}), ...(member.clientUrls.length ? { clientURLs: member.clientUrls } : {}),
    ...(promote ? { isPromote: true } : {}) });
  return Buffer.from(`{"id":${id},${attrs.slice(1)}`);
}

export function bootstrapWire(member: Member): NonNullable<LogEntry["wire"]> {
  return { type: 1, data: encodeConfChange({ type: 0, nodeId: member.id, id: "0", context: memberContext(member) }) };
}

/** `body` is the encoded request of a command when the caller already has it. */
export function encodeLogValue(value: LogValue, current: Configuration, internalIdentity?: AuthIdentity, id = requestId(),
  body?: Buffer): NonNullable<LogEntry["wire"]> {
  if (value.kind === "noop") return { type: 0, data: Buffer.alloc(0) };
  if (value.kind === "authenticate") return { type: 0, data: encodeAuthentication(value.name, value.prefix, id) };
  if (value.kind === "announce") return { type: 0, data: encodeAnnouncement(value.memberId, value.name, value.clientUrls, id) };
  if (value.kind === "checkpoint") return { type: 0, data: encodeLeaseCheckpoint(value.checkpoints, id) };
  if (value.kind === "command") {
    const entry = value.entry.command.kind === "leaseExpire" && internalIdentity ? { ...value.entry, identity: internalIdentity } : value.entry;
    return { type: 0, data: encodeInternalRequest(entry, id, body) };
  }
  if (value.kind !== "configuration") throw new Error("A received Raft entry must retain its original bytes");
  const change = value.change;
  let type: number, nodeId: string, context: Buffer = Buffer.alloc(0);
  if (change.kind === "add") {
    type = change.member.learner ? 3 : 0; nodeId = change.member.id; context = memberContext(change.member);
  } else if (change.kind === "remove") { type = 1; nodeId = change.id; }
  else {
    const member = current.members.find((m) => m.id === change.id);
    if (!member) throw new EtcdError(RpcCode.NotFound, "etcdserver: member not found");
    nodeId = change.id;
    if (change.kind === "update") {
      type = 2; context = memberContext({ ...member, peerUrls: change.peerUrls });
    } else {
      type = 0; context = memberContext({ ...member, learner: false }, true);
    }
  }
  return { type: 1, data: encodeConfChange({ type, nodeId, context, id }) };
}

export function decodeLogEntry(entry: RaftWireEntry, now = Date.now()): LogEntry {
  const wire = { type: entry.type, data: entry.data };
  let value: LogValue, requestId: string | undefined;
  if (entry.type === 1) {
    const change = decodeConfChange(entry.data);
    value = { kind: "confChange", change };
    requestId = change.id;
  }
  else if (entry.type === 0) {
    const decoded = decodeInternalRequest(entry.data, now);
    requestId = decoded.id;
    if (decoded.kind === "entry") value = { kind: "command", entry: decoded.entry };
    else value = decoded;
  } else throw new Error("Unsupported etcd Raft entry type " + entry.type);
  return { index: entry.index, term: entry.term, value, wire, ...(requestId && requestId !== "0" ? { requestId } : {}) };
}

export function encodeLogEntry(entry: LogEntry): RaftWireEntry {
  if (!entry.wire) throw new Error("Raft entry has no etcd wire representation");
  return { index: entry.index, term: entry.term, ...entry.wire };
}

export function applyConfChange(current: Configuration, change: ReturnType<typeof decodeConfChange>, maxLearners = 1): Configuration {
  const config: Configuration = { members: current.members.map((m) => ({ ...m, peerUrls: [...m.peerUrls], clientUrls: [...m.clientUrls] })),
    ...(current.removed?.length ? { removed: [...current.removed] } : {}) };
  if (change.nodeId === "0") return config;
  const existing = config.members.find((m) => m.id === change.nodeId);
  const notFound = () => new EtcdError(RpcCode.NotFound, "etcdserver: member not found");
  const precondition = (message: string) => new EtcdError(RpcCode.FailedPrecondition, "etcdserver: " + message);
  if (config.removed?.includes(change.nodeId)) throw notFound();
  if (change.type === 1) {
    if (!existing) throw notFound();
    if (config.members.some((m) => m.id === change.nodeId)) (config.removed ??= []).push(change.nodeId);
    config.members = config.members.filter((m) => m.id !== change.nodeId);
    return config;
  }
  if (![0, 2, 3].includes(change.type)) throw new Error("Invalid etcd configuration change");
  const context = JSON.parse(change.context.toString().replace(/("id"\s*:\s*)(\d+)/g, '$1"$2"')) as {
    id: string; peerURLs?: string[]; name?: string; clientURLs?: string[]; isLearner?: boolean; isPromote?: boolean;
  };
  if (context.id !== change.nodeId) throw new Error("Mismatched etcd member ID");
  if (context.isPromote || change.type === 2) {
    if (!existing) throw notFound();
    if (context.isPromote && !existing.learner) throw precondition("can only promote a learner member");
  } else if (existing) throw precondition("member ID already exist");
  if (!context.isPromote) {
    const otherUrls = new Set(config.members.filter((m) => change.type !== 2 || m.id !== change.nodeId).flatMap((m) => m.peerUrls));
    if (context.peerURLs?.some((url) => otherUrls.has(url))) throw precondition("Peer URLs already exists");
  }
  if (change.type === 3 && context.isLearner && config.members.filter((m) => m.learner).length >= maxLearners) {
    throw precondition("too many learner members in cluster");
  }
  if (context.isPromote) {
    if (!existing) throw new Error("Unknown etcd learner");
    existing.learner = false;
  } else if (change.type === 2) {
    if (!existing || !context.peerURLs) throw new Error("Unknown etcd member");
    existing.peerUrls = [...context.peerURLs];
  } else if (!existing) {
    config.members.push({ id: change.nodeId, name: context.name ?? "", peerUrls: context.peerURLs ?? [],
      clientUrls: context.clientURLs ?? [], learner: change.type === 3 || context.isLearner === true });
  }
  return config;
}
