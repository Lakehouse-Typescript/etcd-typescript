import { setTimeout as delay } from "node:timers/promises";
import { int64 } from "../core/bytes.js";
import type { EtcdClient } from "./client.js";

export class Lease {
  private controller: AbortController | undefined;
  private maintaining: Promise<void> | undefined;
  private readonly ttlSeconds: bigint;

  constructor(private readonly client: EtcdClient, readonly id: string, readonly ttl: string) {
    this.ttlSeconds = int64(ttl);
  }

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
    let deadline = Date.now() + Number(ttl) * 1000;
    while (!signal.aborted) {
      const remaining = deadline - Date.now();
      if (remaining <= 0) return;
      try {
        ttl = int64(await this.client.keepAliveOnce(this.id, {
          signal, timeoutMs: Math.max(1, Math.min(remaining, Math.ceil(Number(ttl) * 1000 / 3))),
        }));
        if (ttl <= 0n) return;
        deadline = Date.now() + Number(ttl) * 1000;
        await delay(Math.max(100, Math.min(Number(ttl) * 1000 / 3, 2_147_483_647)), undefined, { signal, ref: false });
      } catch {
        if (signal.aborted || this.client.transport.isClosed) return;
        this.client.transport.rotate();
        try { await delay(Math.max(1, Math.min(500, deadline - Date.now())), undefined, { signal, ref: false }); } catch { return; }
      }
    }
  }

  stop(): void { this.controller?.abort(); }
  async revoke(): Promise<void> {
    this.stop();
    await this.client.revokeLease(this.id);
  }
}
