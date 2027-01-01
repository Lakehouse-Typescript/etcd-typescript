import { leaseNow } from "../core/lease-clock.js";
import type { Client } from "@grpc/grpc-js";
import { setTimeout as delay } from "node:timers/promises";
import { int64 } from "../core/bytes.js";
import type { Int64Text } from "../core/messages.js";
import type { EtcdClient } from "./client.js";
import type { CallOptions } from "./transport.js";

/** A lease from `client.grantLease()`. Keys written with it are deleted when it ends. */
export class Lease {
  private controller: AbortController | undefined;
  private maintaining: Promise<void> | undefined;
  private readonly ttlSeconds: bigint;

  constructor(
    private readonly client: EtcdClient,
    /** The ID to pass as `lease` when writing a key. */
    readonly id: Int64Text,
    /** The seconds that etcd granted. Etcd raises a very short time, so this can be more than requested. */
    readonly ttl: Int64Text,
    /** When the lease was requested. Etcd cannot have started to count earlier. */
    private readonly requested = leaseNow(),
  ) {
    this.ttlSeconds = int64(ttl);
  }

  /** Renews the lease until `stop()` or `revoke()`. The promise resolves when the renewal ends, also when etcd ended the lease, so do not await it before going on. */
  keepAlive(): Promise<void> {
    if (this.maintaining) return this.maintaining;
    const controller = new AbortController();
    this.controller = controller;
    this.maintaining = this.maintain(controller.signal).finally(() => {
      if (this.controller === controller) {
        this.controller = undefined;
        this.maintaining = undefined;
      }
    });
    return this.maintaining;
  }

  private async maintain(signal: AbortSignal): Promise<void> {
    let ttl = this.ttlSeconds;
    // Counted from before the request, so that this side never believes in the lease for longer than etcd does.
    let deadline = this.requested + Number(ttl) * 1000, endpoint: Client | undefined;
    // Something else may have renewed a lease that looks expired here, so the first attempt asks in any case.
    for (let first = true; !signal.aborted; first = false) {
      const remaining = deadline - leaseNow(), third = Math.ceil(Number(ttl) * 1000 / 3);
      if (remaining <= 0 && !first) return;
      try {
        const sent = leaseNow();
        endpoint = this.client.transport.endpoint;
        ttl = int64(await this.client.keepAliveOnce(this.id, {
          signal, timeoutMs: Math.max(1, remaining <= 0 ? third : Math.min(remaining, third)),
        }));
        if (ttl <= 0n) return;
        deadline = sent + Number(ttl) * 1000;
        await delay(Math.max(100, Math.min(Number(ttl) * 1000 / 3, 2_147_483_647)), undefined, { signal, ref: false });
      } catch {
        if (signal.aborted || this.client.transport.isClosed) return;
        // Whatever the reason was, another endpoint may still be able to save the lease.
        this.client.transport.rotate(endpoint);
        try { await delay(Math.max(1, Math.min(500, deadline - leaseNow())), undefined, { signal, ref: false }); } catch { return; }
      }
    }
  }

  /** Stops renewing. The lease ends after its remaining seconds. */
  stop(): void {
    this.controller?.abort();
    // A later `keepAlive()` starts anew.
    this.controller = undefined;
    this.maintaining = undefined;
  }
  /** Ends the lease now and deletes its keys. */
  async revoke(options?: CallOptions): Promise<void> {
    this.stop();
    await this.client.revokeLease(this.id, options);
  }
}
