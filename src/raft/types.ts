import type { Entry, StateSnapshot } from "../core/state.js";
import type { AuthIdentity } from "../core/auth.js";
import type { DecodedRequest } from "./requests.js";
import type { BoltView } from "../storage/bolt-db.js";
import type { RaftConfChange, RaftConfState } from "./codec.js";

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
/** The IDs of a cluster and one of its members, and the first configuration of the cluster. */
export interface NodeIdentity { clusterId: string; memberId: string; genesis: Configuration }
/** A backend file that stays readable until its view is closed, and the place in the log that it belongs to. */
export interface OpenBackend { index: number; term: number; configuration: Configuration; clusterVersion: string; view: BoltView }

export interface VoteRequest { term: number; candidateId: string; lastIndex: number; lastTerm: number; transfer?: boolean; preVote?: boolean }
export interface VoteResponse { term: number; granted: boolean }
export interface HeartbeatRequest { term: number; leaderId: string; commitIndex: number }
export interface AppendRequest {
  term: number; leaderId: string; previousIndex: number; previousTerm: number;
  entries: LogEntry[]; commitIndex: number;
}
export interface AppendResponse { term: number; success: boolean; nextIndex: number; needSnapshot?: boolean }
/** A snapshot for another member. The transport takes the backend file, the state in memory, or a given snapshot. */
export interface SnapshotRequest { term: number; leaderId: string; snapshot?: Snapshot; open?(): Promise<OpenBackend>; full?(): Snapshot }
/** A snapshot from the leader. Without a state, its backend is already in the staged file for this index. */
export interface ReceivedSnapshot {
  term: number; leaderId: string; snapshot: Pick<Snapshot, "index" | "term"> & Partial<Snapshot>; membership?: RaftConfState;
}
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
