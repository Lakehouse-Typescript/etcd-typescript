import type { Raft } from "../raft/node.js";
import type { Member, PeerHash, PeerTransport } from "../raft/types.js";
import { EtcdServerError } from "../core/errors.js";

interface PeerResult { member: Member; hash?: PeerHash }

export class IntegrityMonitor {
  private readonly timers: NodeJS.Timeout[] = [];
  private stopped = false;
  private checking = false;
  private checkingCompactions = false;
  private checkedRevision = 0n;

  constructor(private readonly raft: Raft, private readonly transport: PeerTransport,
    private readonly initial: boolean, private readonly compact: boolean,
    private readonly intervalMs: number, private readonly compactIntervalMs: number,
    private readonly log: (event: string, fields: Record<string, unknown>) => void) {
    if (!Number.isSafeInteger(intervalMs) || intervalMs < 0 || intervalMs > 2_147_483_647 ||
      !Number.isSafeInteger(compactIntervalMs) || compactIntervalMs < 1 || compactIntervalMs > 2_147_483_647) {
      throw new EtcdServerError("INVALID_OPTIONS", "Invalid integrity check interval");
    }
  }

  private async localHash(): Promise<PeerHash> {
    const mvcc = this.raft.state.mvcc, revision = mvcc.revision.toString();
    return { revision, ...await mvcc.hash() };
  }

  private async peers(revision: bigint): Promise<PeerResult[]> {
    return Promise.all(this.raft.configuration.members.filter((m) => m.id !== this.raft.id).map(async (member) => {
      try { return { member, hash: await this.transport.peerHash(member, revision) }; }
      catch { return { member }; }
    }));
  }

  async checkInitial(): Promise<void> {
    if (!this.initial || !this.raft.initialized) return;
    const local = await this.localHash();
    for (const { hash } of await this.peers(BigInt(local.hash_revision))) {
      if (hash && hash.compact_revision === local.compact_revision && hash.hash !== local.hash) {
        throw new EtcdServerError("INVALID_DATA_DIR", this.raft.id === "0" ? "found data inconsistency with peers" :
          BigInt(this.raft.id).toString(16).padStart(16, "0") + " found data inconsistency with peers");
      }
    }
  }

  private async alarm(memberId: string): Promise<void> {
    if (this.stopped || !this.raft.isLeader) return;
    const auth = this.raft.state.auth;
    await this.raft.execute({ kind: "apply", entry: {
      command: { kind: "alarm", action: "ACTIVATE", memberId, alarm: "CORRUPT" },
      ...(auth.enabled ? { identity: { name: "root", revision: auth.revision } } : {}),
    } });
    this.log("integrity.corruption_detected", { memberId });
  }

  private async check(): Promise<void> {
    if (this.stopped || this.checking || !this.raft.isLeader) return;
    this.checking = true;
    try {
      const before = await this.localHash(), peers = await this.peers(BigInt(before.hash_revision));
      await this.raft.linearizeLocal();
      const after = await this.localHash();
      if (before.revision === after.revision && before.compact_revision === after.compact_revision && before.hash !== after.hash) {
        await this.alarm(this.raft.id);
        return;
      }
      for (const { member, hash } of peers) {
        if (!hash) continue;
        if (BigInt(hash.revision) > BigInt(after.revision) || BigInt(hash.compact_revision) > BigInt(after.compact_revision) ||
          hash.compact_revision === before.compact_revision && hash.hash !== before.hash) {
          await this.alarm(member.id);
          return;
        }
      }
    } finally { this.checking = false; }
  }

  private async checkCompactions(): Promise<void> {
    if (this.stopped || this.checkingCompactions || !this.raft.isLeader) return;
    this.checkingCompactions = true;
    try {
      const hashes = [...this.raft.state.mvcc.compactHashes()].reverse();
      for (const local of hashes) {
        const revision = BigInt(local.hash_revision);
        if (revision <= this.checkedRevision) break;
        const peers = await this.peers(revision);
        if (!peers.length) return;
        const groups = new Map<number, string[]>([[local.hash, [this.raft.id]]]);
        let checked = 0;
        for (const { member, hash } of peers) {
          if (!hash || hash.compact_revision !== local.compact_revision) continue;
          checked++;
          const members = groups.get(hash.hash) ?? [];
          members.push(member.id);
          groups.set(hash.hash, members);
        }
        if (groups.size === 1) {
          if (checked === peers.length) { this.checkedRevision = revision; return; }
          continue;
        }
        const quorum = Math.floor((peers.length + 1) / 2) + 1;
        const majority = [...groups].find(([, members]) => members.length >= quorum);
        if (!majority) await this.alarm("0");
        else for (const [hash, members] of groups) {
          if (hash !== majority[0]) for (const id of members) await this.alarm(id);
        }
        return;
      }
    } finally { this.checkingCompactions = false; }
  }

  start(): void {
    if (this.stopped || this.timers.length) return;
    const schedule = (interval: number, action: () => Promise<void>) => {
      const timer = setInterval(() => {
        void action().catch((error: unknown) => this.log("integrity.check_failed", {
          error: error instanceof Error ? error.message : String(error),
        }));
      }, interval);
      timer.unref();
      this.timers.push(timer);
    };
    if (this.intervalMs) schedule(this.intervalMs, () => this.check());
    if (this.compact) schedule(this.compactIntervalMs, () => this.checkCompactions());
  }

  stop(): void {
    this.stopped = true;
    for (const timer of this.timers) clearInterval(timer);
    this.timers.length = 0;
  }
}
