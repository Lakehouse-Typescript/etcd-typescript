import type * as grpc from "@grpc/grpc-js";
import type { AuthIdentity } from "../core/auth.js";
import { inRange, int64 } from "../core/bytes.js";
import { EtcdError, RpcCode } from "../core/errors.js";
import type { WatchEvent } from "../core/messages.js";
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
  const code = error instanceof EtcdError ? error.status : RpcCode.Internal;
  const details = error instanceof EtcdError ? error.message : "etcdserver: internal error";
  return Object.assign(new Error(details), { code, details });
}

/** The most revisions in one message, as in etcd. */
const BATCH_REVISIONS = 1000;
/** A message that has this many bytes gets no further revision. */
const BATCH_BYTES = 4 * 1024 * 1024;
/** The answers that may wait for a client that sends requests without reading. */
const MAX_QUEUED_BYTES = 32 * 1024 * 1024;

/** About how much memory an event holds. */
function eventSize({ kv, prev_kv: previous }: WatchEvent): number {
  return 200 + kv.key.length + kv.value.length + (previous ? 200 + previous.key.length + previous.value.length : 0);
}

function messageSize(message: Wire): number {
  let size = 200;
  for (const event of message.events as WatchEvent[] ?? []) size += eventSize(event);
  return size;
}

/**
 * The watches of one stream. While the client reads slower than keys change, its watches stay behind and continue from the history
 * when there is room again, so that a slow reader costs no memory.
 */
export class WatchStream {
  private readonly watches = new Map<string, Watcher>();
  private readonly queue: Array<{ message: Wire; size: number }> = [];
  private queuedBytes = 0;
  private blocked = false;
  private closed = false;
  /** Whether the client asked for the revision that all its watches have reached. */
  private progressRequested = false;
  private nextId = 0n;
  private chain = Promise.resolve();
  /** The users and permissions that the watches were last checked against. */
  private checkedAuth = "";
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
        const { revision } = this.router.raft.state.mvcc;
        // A progress report promises that every event up to its revision was sent.
        if (watch.notify && watch.startRevision <= revision && watch.next > revision) this.progress(watch.id);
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
      const size = messageSize(message);
      this.queuedBytes += size;
      if (this.queuedBytes > MAX_QUEUED_BYTES && !message.events) {
        this.fail(new EtcdError(RpcCode.ResourceExhausted, "etcdserver: watch buffer is full"));
        return;
      }
      this.queue.push({ message, size });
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
      const { message, size } = this.queue.shift()!;
      this.queuedBytes -= size;
      this.router.metrics.pendingEvents -= message.events?.length ?? 0;
      this.writeMessage(message);
    }
    this.pump();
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
      this.pump();
    } else if (request.cancel_request) {
      const id = int64(request.cancel_request.watch_id).toString();
      if (this.removeWatch(id)) this.send({ header: this.router.header(), watch_id: id, canceled: true });
    } else if (request.progress_request) {
      this.progressRequested = true;
      this.pump();
    }
  }

  /** Sends what the watches have not sent yet, for as long as the client takes it. */
  private pump(): void {
    if (this.closed) return;
    this.checkPermissions();
    const { revision } = this.router.raft.state.mvcc;
    if (!this.blocked) {
      const behind = [...this.watches.values()].filter((watch) => watch.next <= revision);
      // The one that is furthest behind goes first, so that each gets its turn.
      behind.sort((a, b) => a.next < b.next ? -1 : a.next > b.next ? 1 : 0);
      for (const watch of behind) {
        if (this.blocked || this.closed) break;
        this.pumpWatch(watch);
      }
    }
    if (!this.progressRequested || this.closed) return;
    const watches = [...this.watches.values()];
    if (watches.some((watch) => watch.startRevision <= revision && watch.next <= revision)) return;
    this.progressRequested = false;
    if (watches.length && watches.every((watch) => watch.startRevision <= revision)) this.progress();
  }

  private cancel(watch: Watcher, error: unknown): void {
    this.removeWatch(watch.id);
    this.send({ header: this.router.header(), watch_id: watch.id, canceled: true,
      cancel_reason: error instanceof Error ? error.message : "watch cancelled" });
  }

  /** Ends the watches whose user may no longer read the keys, also those that wait for changes. A user stays signed in here. */
  private checkPermissions(): void {
    const { auth } = this.router.raft.state, current = `${auth.enabled} ${auth.revision}`;
    if (current === this.checkedAuth) return;
    this.checkedAuth = current;
    for (const watch of this.watches.values()) {
      const identity = watch.identity ? { ...watch.identity, revision: auth.revision } : undefined;
      try { auth.requireRange(identity, watch.key, watch.end, false); } catch (error) { this.cancel(watch, error); }
    }
  }

  private pumpWatch(watch: Watcher): void {
    const store = this.router.raft.state.mvcc;
    try {
      if (watch.next < store.compactRevision) {
        this.removeWatch(watch.id);
        this.send({ header: this.router.header(), watch_id: watch.id, canceled: true, compact_revision: store.compactRevision.toString() });
        return;
      }
      let pending: WatchEvent[] = [], revisions = 0, bytes = 0;
      const deliver = () => {
        if (pending.length) { this.sendEvents(watch, store.revision, pending); watch.notify = false; }
        pending = []; revisions = 0; bytes = 0;
      };
      while (watch.next <= store.revision) {
        const batches = store.replay(watch.next, BATCH_REVISIONS);
        for (const [revision, batch] of batches) {
          const events = batch.filter((e) => inRange(e.kv.key, watch.key, watch.end));
          if (events.length) {
            if (revisions === BATCH_REVISIONS || bytes >= BATCH_BYTES) {
              deliver();
              // `watch.next` is this revision, where the watch continues later.
              if (this.blocked || this.closed) return;
            }
            for (const event of events) {
              if (watch.filters.has(event.type === "PUT" ? "NOPUT" : "NODELETE")) continue;
              const sent = { type: event.type, kv: event.kv, ...(watch.previous && event.prev_kv ? { prev_kv: event.prev_kv } : {}) };
              pending.push(sent);
              bytes += eventSize(sent);
            }
            revisions++;
          }
          watch.next = revision + 1n;
        }
        if (batches.length < BATCH_REVISIONS) watch.next = store.revision + 1n;
      }
      deliver();
    } catch (error) { this.cancel(watch, error); }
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
    for (const { message } of this.queue) this.router.metrics.pendingEvents -= message.events?.length ?? 0;
    this.watches.clear();
    this.queue.length = 0;
  }
}
