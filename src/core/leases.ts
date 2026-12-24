import { randomBytes } from "node:crypto";
import { EtcdError, errors, RpcCode } from "./errors.js";
import { Histogram } from "./metrics.js";

export interface LeaseRecord { id: string; ttl: string; deadline: string; checkpoint?: string }
export interface LeaseSnapshot { leases: LeaseRecord[] }
/** Times are in milliseconds, and the TTL and the checkpoint in seconds. */
interface Lease { id: string; ttl: number; deadline: number; checkpoint?: number }

function record({ id, ttl, deadline, checkpoint }: Lease): LeaseRecord {
  return { id, ttl: String(ttl), deadline: String(deadline), ...(checkpoint === undefined ? {} : { checkpoint: String(checkpoint) }) };
}

export class LeaseStore {
  readonly metrics = { granted: 0, revoked: 0, renewed: 0,
    ttl: new Histogram(Array.from({ length: 24 }, (_, index) => 2 ** index)) };
  private leases = new Map<string, Lease>();
  /** The leases whose stored form changed since the last `takeChanges()`. */
  private changes: Set<string> | undefined;

  constructor(private readonly deleteAttached: (id: bigint) => void, private readonly minTtl = 2n) {}

  get count(): number { return this.leases.size; }

  exists(id: bigint): boolean { return this.leases.has(id.toString()); }
  get(id: bigint): LeaseRecord | undefined {
    const lease = this.leases.get(id.toString());
    return lease && record(lease);
  }

  newId(): bigint {
    let id: bigint;
    do { id = randomBytes(8).readBigUInt64BE() & ((1n << 63n) - 1n); }
    while (id === 0n || this.exists(id));
    return id;
  }

  grant(id: bigint, ttl: bigint, now: bigint): LeaseRecord {
    if (id === 0n) throw errors.leaseNotFound();
    if (ttl > 9000000000n) throw new EtcdError(RpcCode.OutOfRange, "etcdserver: too large lease TTL");
    if (this.exists(id)) throw new EtcdError(RpcCode.FailedPrecondition, "etcdserver: lease already exists");
    if (ttl < this.minTtl) ttl = this.minTtl;
    const seconds = Number(ttl), lease: Lease = { id: id.toString(), ttl: seconds, deadline: Number(now) + seconds * 1000 };
    this.leases.set(lease.id, lease);
    this.changes?.add(lease.id);
    this.metrics.granted++;
    this.metrics.ttl.observe(seconds);
    return record(lease);
  }

  revoke(id: bigint): void {
    if (!this.leases.delete(id.toString())) throw errors.leaseNotFound();
    this.changes?.add(id.toString());
    this.metrics.revoked++;
    this.deleteAttached(id);
  }

  renew(id: bigint, now: bigint): bigint {
    const lease = this.leases.get(id.toString());
    if (!lease || lease.deadline <= Number(now)) return 0n;
    this.metrics.renewed++;
    lease.deadline = Number(now) + (lease.checkpoint ?? lease.ttl) * 1000;
    return BigInt(lease.ttl);
  }

  promote(now: bigint, extension: bigint): void {
    const start = Number(now + extension);
    for (const lease of this.leases.values()) lease.deadline = start + (lease.checkpoint ?? lease.ttl) * 1000;
  }

  checkpoint(id: bigint, remaining: bigint): void {
    const lease = this.leases.get(id.toString());
    if (!lease || remaining < 0n) return;
    this.changes?.add(lease.id);
    if (remaining === 0n) delete lease.checkpoint;
    else lease.checkpoint = Number(remaining);
  }

  ttl(id: bigint, now: bigint): { ttl: bigint; granted: bigint } {
    const lease = this.leases.get(id.toString());
    if (!lease) return { ttl: -1n, granted: 0n };
    return { ttl: BigInt(Math.max(0, Math.floor((lease.deadline - Number(now)) / 1000))), granted: BigInt(lease.ttl) };
  }

  due(now: bigint): Array<{ id: string; deadline: string }> {
    const time = Number(now), due: Array<{ id: string; deadline: string }> = [];
    for (const { id, deadline } of this.leases.values()) if (deadline <= time) due.push({ id, deadline: String(deadline) });
    return due;
  }

  expire(id: bigint): void {
    // Expiration is decided by the leader before it is committed to the log.
    if (this.exists(id)) this.revoke(id);
  }

  trackChanges(): void { this.changes ??= new Set(); }
  /** The changed leases, without a record for those that are gone. */
  takeChanges(): Array<{ id: string; lease?: LeaseRecord }> {
    const changes = [...this.changes ?? []].map((id) => {
      const lease = this.leases.get(id);
      return { id, ...(lease ? { lease: record(lease) } : {}) };
    });
    this.changes?.clear();
    return changes;
  }

  list(): string[] { return [...this.leases.keys()]; }
  snapshot(): LeaseSnapshot { return { leases: [...this.leases.values()].map(record) }; }
  restore(snapshot: LeaseSnapshot): void {
    this.changes?.clear();
    this.leases = new Map(snapshot.leases.map(({ id, ttl, deadline, checkpoint }) => [id, { id, deadline: Number(deadline),
      ttl: Math.max(Number(ttl), Number(this.minTtl)), ...(checkpoint === undefined ? {} : { checkpoint: Number(checkpoint) }) }]));
  }
}
