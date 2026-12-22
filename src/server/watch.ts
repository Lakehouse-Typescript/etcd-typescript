import type * as grpc from "@grpc/grpc-js";
import type { AuthIdentity } from "../core/auth.js";
import { inRange, int64 } from "../core/bytes.js";
import { EtcdError, RpcCode } from "../core/errors.js";
import type { WatchEvent } from "../core/messages.js";
import { encode } from "../core/state.js";
import { encodeMessage } from "../protocol/schema.js";
import type { RpcContext, RpcRouter, Wire } from "./rpc.js";

interface Watcher {
  id: string;
  key: Buffer;
  end?: Buffer;
  next: bigint;
  previous: boolean;
  progress: boolean;
  notify: boolean;
  startRevision: bigint;
  fragment: boolean;
  filters: Set<string>;
  identity?: AuthIdentity;
}

export function streamError(error: unknown): Error & { code: number; details: string } {
  const code = error instanceof EtcdError ? error.code : RpcCode.Internal;
  const details = error instanceof EtcdError ? error.message : "etcdserver: internal error";
  return Object.assign(new Error(details), { code, details });
}

export class WatchStream {
  private readonly watches = new Map<string, Watcher>();
  private readonly queue: Wire[] = [];
  private queuedBytes = 0;
  private blocked = false;
  private closed = false;
  private nextId = 0n;
  private chain = Promise.resolve();
  private readonly unsubscribe: () => void;
  private readonly progressTimer: NodeJS.Timeout;

  constructor(private readonly call: grpc.ServerDuplexStream<Wire, Wire>, private readonly router: RpcRouter,
    private readonly context: RpcContext) {
    this.router.metrics.watchStreams++;
    this.unsubscribe = router.raft.onApplied(() => this.pump());
    const interval = router.raft.watchProgressNotifyIntervalMs;
    this.progressTimer = setInterval(() => {
      for (const watch of this.watches.values()) {
        if (!watch.progress) continue;
        if (watch.notify && watch.startRevision <= this.router.raft.state.mvcc.revision) this.progress(watch.id);
        watch.notify = true;
      }
    }, Math.min(2_147_483_647, interval + Math.floor(Math.random() * interval / 10)));
    this.progressTimer.unref();
    call.on("data", (request: Wire) => {
      this.chain = this.chain.then(() => this.receive(request)).catch((error: unknown) => this.fail(error));
    });
    call.on("drain", () => this.flush());
    call.on("cancelled", () => this.close());
    call.on("close", () => this.close());
    call.on("error", () => this.close());
  }

  private send(message: Wire): void {
    if (this.closed) return;
    if (this.blocked) {
      const size = encode(message).length;
      this.queuedBytes += size;
      if (this.queuedBytes > 32 * 1024 * 1024 || this.queue.length >= 4096) {
        this.fail(new EtcdError(RpcCode.ResourceExhausted, "etcdserver: watch buffer is full"));
        return;
      }
      this.queue.push(message);
      this.router.metrics.pendingEvents += message.events?.length ?? 0;
    } else {
      this.writeMessage(message);
    }
  }

  private writeMessage(message: Wire): void {
    this.router.metrics.events += message.events?.length ?? 0;
    this.blocked = !this.call.write(message);
  }

  private removeWatch(id: string): boolean {
    if (!this.watches.delete(id)) return false;
    this.router.metrics.watchers--;
    return true;
  }

  private flush(): void {
    if (this.closed) return;
    this.blocked = false;
    while (this.queue.length && !this.blocked) {
      const message = this.queue.shift()!;
      this.queuedBytes -= encode(message).length;
      this.router.metrics.pendingEvents -= message.events?.length ?? 0;
      this.writeMessage(message);
    }
  }

  private progress(id = "-1"): void {
    this.send({ header: this.router.header(), watch_id: id });
  }

  private async receive(request: Wire): Promise<void> {
    if (this.closed) return;
    if (request.create_request) {
      const r = request.create_request as Wire;
      const key = r.key?.length ? Buffer.from(r.key) : Buffer.from([0]);
      const end = r.range_end?.length ? Buffer.from(r.range_end) : undefined;
      const revision = int64(r.start_revision);
      const rejected = (reason: string) => this.send({ header: this.router.header(), watch_id: "-1",
        created: true, canceled: true, cancel_reason: reason });
      if (revision < 0n) {
        rejected("etcdserver: mvcc: required revision has been compacted");
        return;
      }
      let identity: AuthIdentity | undefined;
      try {
        identity = await this.router.authorize(this.context);
        this.router.raft.state.auth.requireRange(identity, key, end, false);
      } catch (error) {
        const detail = error instanceof EtcdError ? error.message : "etcdserver: permission denied";
        const code = detail.includes("invalid auth token") ? "Unauthenticated"
          : detail.includes("user name is empty") || detail.includes("revision of auth store is old") ? "InvalidArgument" : "PermissionDenied";
        rejected(`rpc error: code = ${code} desc = ${code === "PermissionDenied" ? "etcdserver: permission denied" : detail}`);
        return;
      }
      if (end && !(end.length === 1 && end[0] === 0) && Buffer.compare(key, end) >= 0) {
        rejected("mvcc: watcher range is empty");
        return;
      }
      let id = int64(r.watch_id);
      if (id === 0n) {
        while (this.watches.has(this.nextId.toString())) this.nextId++;
        id = this.nextId++;
      }
      if (this.watches.has(id.toString())) {
        rejected("mvcc: duplicate watch ID provided on the WatchStream");
        return;
      }
      if (this.closed) return;
      const watch: Watcher = {
        id: id.toString(), key, ...(end ? { end } : {}),
        ...(identity ? { identity } : {}),
        next: revision > 0n ? revision : this.router.raft.state.mvcc.revision + 1n,
        previous: Boolean(r.prev_kv), progress: Boolean(r.progress_notify), fragment: Boolean(r.fragment),
        notify: true, startRevision: revision,
        filters: new Set((r.filters ?? []).map((f: string | number) => f === 0 ? "NOPUT" : f === 1 ? "NODELETE" : String(f))),
      };
      this.watches.set(watch.id, watch);
      this.router.metrics.watchers++;
      this.send({ header: this.router.header(), watch_id: watch.id, created: true });
      this.pumpWatch(watch);
    } else if (request.cancel_request) {
      const id = int64(request.cancel_request.watch_id).toString();
      if (this.removeWatch(id)) this.send({ header: this.router.header(), watch_id: id, canceled: true });
    } else if (request.progress_request) {
      this.pump();
      const watches = [...this.watches.values()], revision = this.router.raft.state.mvcc.revision;
      if (watches.length && watches.every((watch) => watch.startRevision <= revision)) this.progress();
    }
  }

  private pump(): void {
    if (this.closed) return;
    for (const watch of [...this.watches.values()]) this.pumpWatch(watch);
  }

  private pumpWatch(watch: Watcher): void {
    const store = this.router.raft.state.mvcc;
    try {
      const auth = this.router.raft.state.auth;
      // An established watch keeps its authenticated user while permissions are rechecked.
      const identity = watch.identity ? { ...watch.identity, revision: auth.revision } : undefined;
      auth.requireRange(identity, watch.key, watch.end, false);
      if (watch.next < store.compactRevision) {
        this.removeWatch(watch.id);
        this.send({ header: this.router.header(), watch_id: watch.id, canceled: true, compact_revision: store.compactRevision.toString() });
        return;
      }
      if (watch.next > store.revision) return;
      let pending: WatchEvent[] = [], revisions = 0;
      for (const [revision, batch] of store.replay(watch.next)) {
        const events = batch.filter((e) => inRange(e.kv.key, watch.key, watch.end));
        if (events.length) {
          if (revisions === 1000) {
            if (pending.length) { this.sendEvents(watch, store.revision, pending); watch.notify = false; }
            pending = []; revisions = 0;
          }
          for (const event of events) {
            if (!watch.filters.has(event.type === "PUT" ? "NOPUT" : "NODELETE")) {
              pending.push({ type: event.type, kv: event.kv, ...(watch.previous && event.prev_kv ? { prev_kv: event.prev_kv } : {}) });
            }
          }
          revisions++;
        }
        watch.next = revision + 1n;
      }
      if (pending.length) { this.sendEvents(watch, store.revision, pending); watch.notify = false; }
      if (watch.next <= store.revision) watch.next = store.revision + 1n;
    } catch (error) {
      this.removeWatch(watch.id);
      this.send({ header: this.router.header(), watch_id: watch.id, canceled: true,
        cancel_reason: error instanceof Error ? error.message : "watch cancelled" });
    }
  }

  private sendEvents(watch: Watcher, revision: bigint, events: WatchEvent[]): void {
    const response = { header: this.router.header(revision.toString()), watch_id: watch.id };
    const limit = this.router.raft.maxRequestBytes + 512 * 1024;
    if (!watch.fragment || events.length < 2) { this.send({ ...response, events }); return; }
    const sizes = events.map((event) => {
      const size = encodeMessage("mvccpb.Event", { ...event }).length;
      let length = size, prefix = 1;
      while (length >= 128) { prefix++; length = Math.floor(length / 128); }
      return 1 + prefix + size;
    });
    const base = encodeMessage("etcdserverpb.WatchResponse", response).length;
    if (base + sizes.reduce((sum, size) => sum + size, 0) < limit) {
      this.send({ ...response, events });
      return;
    }
    const fragmentBase = encodeMessage("etcdserverpb.WatchResponse", { ...response, fragment: true }).length;
    let chunk: WatchEvent[] = [], size = fragmentBase;
    for (const [index, event] of events.entries()) {
      const length = sizes[index]!;
      if (chunk.length && size + length >= limit) {
        this.send({ ...response, events: chunk, fragment: true });
        chunk = []; size = fragmentBase;
      }
      chunk.push(event); size += length;
    }
    this.send({ ...response, events: chunk });
  }

  private fail(error: unknown): void {
    if (this.closed) return;
    this.close();
    this.call.emit("error", streamError(error));
  }

  private close(): void {
    if (this.closed) return;
    this.closed = true;
    this.unsubscribe();
    clearInterval(this.progressTimer);
    this.router.metrics.watchStreams--;
    this.router.metrics.watchers -= this.watches.size;
    for (const message of this.queue) this.router.metrics.pendingEvents -= message.events?.length ?? 0;
    this.watches.clear();
    this.queue.length = 0;
  }
}
