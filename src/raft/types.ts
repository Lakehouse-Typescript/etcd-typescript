import type { Entry, StateSnapshot } from "../core/state.js";
import type { AuthIdentity } from "../core/auth.js";
import type { DecodedRequest } from "./requests.js";
import type { RaftConfChange } from "./codec.js";

export interface Member {
  id: string;
  name: string;
  peerUrls: string[];
  clientUrls: string[];
  learner: boolean;
}

export interface Configuration { members: Member[]; removed?: string[] }
export interface HardState { term: number; votedFor: string | null; commitIndex: number }
export type LogValue =
  | { kind: "command"; entry: Entry }
  | { kind: "configuration"; change: MembershipChange; identity?: AuthIdentity }
  | { kind: "confChange"; change: RaftConfChange }
  | Extract<DecodedRequest, { kind: "announce" | "checkpoint" | "authenticate" }>
  | { kind: "noop" };
export interface LogEntry { index: number; term: number; value: LogValue; wire?: { type: number; data: Buffer }; requestId?: string }
export interface Snapshot {
  index: number;
  term: number;
  configuration: Configuration;
  state: StateSnapshot;
}
export interface NodeIdentity { clusterId: string; memberId: string; genesis: Configuration }
export interface PersistentState {
  hard: HardState;
  snapshot?: Snapshot;
  entries: LogEntry[];
}

export interface VoteRequest { term: number; candidateId: string; lastIndex: number; lastTerm: number; transfer?: boolean; preVote?: boolean }
export interface VoteResponse { term: number; granted: boolean }
export interface HeartbeatRequest { term: number; leaderId: string; commitIndex: number }
export interface AppendRequest {
  term: number; leaderId: string; previousIndex: number; previousTerm: number;
  entries: LogEntry[]; commitIndex: number;
}
export interface AppendResponse { term: number; success: boolean; nextIndex: number; needSnapshot?: boolean }
export interface SnapshotRequest { term: number; leaderId: string; snapshot: Snapshot }
export interface SnapshotResponse { term: number; index: number }
export interface ProposalResult { index: number; value: unknown }
export interface PeerHash { revision: string; hash: number; compact_revision: string; hash_revision: string }
export type MembershipChange =
  | { kind: "add"; member: Member }
  | { kind: "remove" | "promote"; id: string }
  | { kind: "update"; id: string; peerUrls: string[] };
export type Operation =
  | { kind: "apply"; entry: Entry; token?: string }
  | { kind: "authenticate"; name: string; prefix: string }
  | { kind: "leaseTtl"; id: string }
  | { kind: "transfer"; target: string }
  | { kind: "membership"; change: MembershipChange; identity?: AuthIdentity; token?: string }
  | { kind: "announce"; member: Member };

export interface PeerTransport {
  probe?(member: Member, signal: AbortSignal): Promise<void>;
  memberVersion?(member: Member): Promise<string>;
  peerHash(member: Member, revision: bigint): Promise<PeerHash>;
  heartbeat(member: Member, request: HeartbeatRequest): Promise<number>;
  vote(member: Member, request: VoteRequest): Promise<VoteResponse>;
  append(member: Member, request: AppendRequest): Promise<AppendResponse>;
  snapshot(member: Member, request: SnapshotRequest): Promise<SnapshotResponse>;
  timeoutNow(member: Member, term: number, leaderId: string): Promise<void>;
  forward(member: Member, operation: Operation): Promise<ProposalResult>;
}
