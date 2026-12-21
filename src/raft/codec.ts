import { encodeBytes, encodeVarints, readFields, wireBytes, wireNumber, type WireValue } from "../protocol/wire.js";

// Field numbers and enum values follow go.etcd.io/raft/v3 v3.7.0 raftpb/raft.proto.
export enum RaftMessageType {
  Hup = 0, Beat = 1, Prop = 2, App = 3, AppResp = 4, Vote = 5, VoteResp = 6, Snap = 7,
  Heartbeat = 8, HeartbeatResp = 9, Unreachable = 10, SnapStatus = 11, CheckQuorum = 12,
  TransferLeader = 13, TimeoutNow = 14, ReadIndex = 15, ReadIndexResp = 16, PreVote = 17, PreVoteResp = 18,
  StorageAppend = 19, StorageAppendResp = 20, StorageApply = 21, StorageApplyResp = 22, ForgetLeader = 23,
}
export interface RaftWireEntry { type: number; term: number; index: number; data: Buffer }
export interface RaftConfState {
  voters: string[]; learners: string[]; votersOutgoing: string[]; learnersNext: string[]; autoLeave: boolean;
}
export interface RaftWireSnapshot { data: Buffer; index: number; term: number; configuration: RaftConfState }
export interface RaftWireMessage {
  type: RaftMessageType; to: string; from: string; term: number; logTerm: number; index: number;
  entries: RaftWireEntry[]; commit: number; reject: boolean; rejectHint: number; context: Buffer;
  snapshot?: RaftWireSnapshot; vote?: string; responses?: RaftWireMessage[];
}
export interface RaftConfChange { type: number; nodeId: string; context: Buffer; id: string }

function safe(n: bigint): number {
  const value = Number(n);
  if (!Number.isSafeInteger(value)) throw new Error("Raft index exceeds the supported integer range");
  return value;
}
function messages(fields: Map<number, WireValue[]>, field: number): Buffer[] {
  return (fields.get(field) ?? []).map((value) => {
    if (!Buffer.isBuffer(value)) throw new Error("Invalid Raft message");
    return value;
  });
}
function ids(fields: Map<number, WireValue[]>, field: number): string[] {
  const result: string[] = [];
  for (const value of fields.get(field) ?? []) {
    if (typeof value === "bigint") result.push(value.toString());
    else {
      // Repeated integers may also use packed encoding.
      let n = 0n, shift = 0n;
      for (const byte of value) {
        if (shift > 63n || shift === 63n && byte > 1) throw new Error("Invalid Raft member ID");
        n |= BigInt(byte & 127) << shift;
        if (byte & 128) shift += 7n;
        else { result.push(n.toString()); n = 0n; shift = 0n; }
      }
      if (shift !== 0n) throw new Error("Invalid Raft member ID");
    }
  }
  return result;
}

export function encodeConfState(state: RaftConfState): Buffer {
  return Buffer.concat([
    ...state.voters.map((id) => encodeVarints([[1, BigInt(id)]])),
    ...state.learners.map((id) => encodeVarints([[2, BigInt(id)]])),
    ...state.votersOutgoing.map((id) => encodeVarints([[3, BigInt(id)]])),
    ...state.learnersNext.map((id) => encodeVarints([[4, BigInt(id)]])),
    encodeVarints([[5, state.autoLeave ? 1n : 0n]]),
  ]);
}
export function decodeConfState(data: Buffer): RaftConfState {
  const f = readFields(data);
  return { voters: ids(f, 1), learners: ids(f, 2), votersOutgoing: ids(f, 3), learnersNext: ids(f, 4), autoLeave: wireNumber(f, 5) !== 0n };
}
export function encodeRaftEntry(entry: RaftWireEntry): Buffer {
  return Buffer.concat([encodeVarints([[1, BigInt(entry.type)], [2, BigInt(entry.term)], [3, BigInt(entry.index)]]),
    ...(entry.data.length ? [encodeBytes(4, entry.data)] : [])]);
}
export function decodeRaftEntry(data: Buffer): RaftWireEntry {
  const f = readFields(data);
  return { type: safe(wireNumber(f, 1)), term: safe(wireNumber(f, 2)), index: safe(wireNumber(f, 3)), data: wireBytes(f, 4) };
}
export function encodeSnapshot(snapshot: RaftWireSnapshot): Buffer {
  const metadata = Buffer.concat([encodeBytes(1, encodeConfState(snapshot.configuration)),
    encodeVarints([[2, BigInt(snapshot.index)], [3, BigInt(snapshot.term)]])]);
  return Buffer.concat([...(snapshot.data.length ? [encodeBytes(1, snapshot.data)] : []), encodeBytes(2, metadata)]);
}
export function decodeSnapshot(data: Buffer): RaftWireSnapshot {
  const f = readFields(data), m = readFields(wireBytes(f, 2));
  return { data: wireBytes(f, 1), index: safe(wireNumber(m, 2)), term: safe(wireNumber(m, 3)), configuration: decodeConfState(wireBytes(m, 1)) };
}
export function encodeRaftMessage(message: RaftWireMessage): Buffer {
  return Buffer.concat([
    encodeVarints([[1, BigInt(message.type)], [2, BigInt(message.to)], [3, BigInt(message.from)], [4, BigInt(message.term)],
      [5, BigInt(message.logTerm)], [6, BigInt(message.index)], [8, BigInt(message.commit)], [10, message.reject ? 1n : 0n],
      [11, BigInt(message.rejectHint)], [13, BigInt(message.vote ?? "0")]]),
    ...message.entries.map((entry) => encodeBytes(7, encodeRaftEntry(entry))),
    ...(message.snapshot ? [encodeBytes(9, encodeSnapshot(message.snapshot))] : []),
    ...(message.context.length ? [encodeBytes(12, message.context)] : []),
    ...(message.responses ?? []).map((response) => encodeBytes(14, encodeRaftMessage(response))),
  ]);
}
export function decodeRaftMessage(data: Buffer): RaftWireMessage {
  const f = readFields(data), snap = f.has(9) ? decodeSnapshot(wireBytes(f, 9)) : undefined;
  return { type: safe(wireNumber(f, 1)), to: wireNumber(f, 2).toString(), from: wireNumber(f, 3).toString(),
    term: safe(wireNumber(f, 4)), logTerm: safe(wireNumber(f, 5)), index: safe(wireNumber(f, 6)),
    entries: messages(f, 7).map(decodeRaftEntry), commit: safe(wireNumber(f, 8)), reject: wireNumber(f, 10) !== 0n,
    rejectHint: safe(wireNumber(f, 11)), context: wireBytes(f, 12), ...(snap ? { snapshot: snap } : {}),
    ...(f.has(13) ? { vote: wireNumber(f, 13).toString() } : {}),
    ...(f.has(14) ? { responses: messages(f, 14).map(decodeRaftMessage) } : {}) };
}
export function raftMessage(fields: Partial<RaftWireMessage> & Pick<RaftWireMessage, "type" | "to" | "from">): RaftWireMessage {
  return { term: 0, logTerm: 0, index: 0, entries: [], commit: 0, reject: false, rejectHint: 0, context: Buffer.alloc(0), ...fields };
}
export function encodeConfChange(change: RaftConfChange): Buffer {
  return Buffer.concat([encodeVarints([[1, BigInt(change.id)], [2, BigInt(change.type)], [3, BigInt(change.nodeId)]]),
    ...(change.context.length ? [encodeBytes(4, change.context)] : [])]);
}
export function decodeConfChange(data: Buffer): RaftConfChange {
  const f = readFields(data);
  return { id: wireNumber(f, 1).toString(), type: safe(wireNumber(f, 2)), nodeId: wireNumber(f, 3).toString(), context: wireBytes(f, 4) };
}
