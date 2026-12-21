import { randomBytes } from "node:crypto";
import { int64 } from "./bytes.js";
import { EtcdError, errors, RpcCode } from "./errors.js";
import { Histogram } from "./metrics.js";

export interface LeaseRecord { id: string; ttl: string; deadline: string; checkpoint?: string }
export interface LeaseSnapshot { leases: LeaseRecord[] }

export class LeaseStore {
  readonly metrics = { granted: 0, revoked: 0, renewed: 0,
    ttl: new Histogram(Array.from({ length: 24 }, (_, index) => 2 ** index)) };
  private leases = new Map<string, LeaseRecord>();

  constructor(private readonly deleteAttached: (id: bigint) => void, private readonly minTtl = 2n) {}

  get count(): number { return this.leases.size; }

  exists(id: bigint): boolean { return this.leases.has(id.toString()); }
  get(id: bigint): LeaseRecord | undefined {
    const lease = this.leases.get(id.toString());
    return lease ? { ...lease } : undefined;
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
    const record = { id: id.toString(), ttl: ttl.toString(), deadline: (now + ttl * 1000n).toString() };
    this.leases.set(record.id, record);
    this.metrics.granted++;
    this.metrics.ttl.observe(Number(ttl));
    return { ...record };
  }

  revoke(id: bigint): void {
    if (!this.leases.delete(id.toString())) throw errors.leaseNotFound();
    this.metrics.revoked++;
    this.deleteAttached(id);
  }

  renew(id: bigint, now: bigint): bigint {
    const lease = this.leases.get(id.toString());
    if (!lease) return 0n;
    this.metrics.renewed++;
    lease.deadline = (now + int64(lease.checkpoint ?? lease.ttl) * 1000n).toString();
    return int64(lease.ttl);
  }

  promote(now: bigint, extension: bigint): void {
    for (const lease of this.leases.values()) {
      lease.deadline = (now + BigInt(lease.checkpoint ?? lease.ttl) * 1000n + extension).toString();
    }
  }

  checkpoint(id: bigint, remaining: bigint): void {
    const lease = this.leases.get(id.toString());
    if (!lease || remaining < 0n) return;
    if (remaining === 0n) delete lease.checkpoint;
    else lease.checkpoint = remaining.toString();
  }

  ttl(id: bigint, now: bigint): { ttl: bigint; granted: bigint } {
    const lease = this.leases.get(id.toString());
    if (!lease) return { ttl: -1n, granted: 0n };
    const remaining = BigInt(lease.deadline) - now;
    return { ttl: remaining <= 0n ? 0n : remaining / 1000n, granted: int64(lease.ttl) };
  }

  due(now: bigint): Array<{ id: string; deadline: string }> {
    return [...this.leases.values()].filter((lease) => BigInt(lease.deadline) <= now)
      .map(({ id, deadline }) => ({ id, deadline }));
  }

  expire(id: bigint, deadline: string, now: bigint): void {
    const lease = this.leases.get(id.toString());
    if (lease && lease.deadline === deadline && BigInt(deadline) <= now) this.revoke(id);
  }

  list(): string[] { return [...this.leases.keys()]; }
  snapshot(): LeaseSnapshot { return { leases: [...this.leases.values()].map((l) => ({ ...l })) }; }
  restore(snapshot: LeaseSnapshot): void {
    this.leases = new Map(snapshot.leases.map((lease) => [lease.id, { ...lease,
      ttl: BigInt(lease.ttl) < this.minTtl ? this.minTtl.toString() : lease.ttl }]));
  }
}
