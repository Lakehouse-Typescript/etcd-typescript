import type { KeyValue } from "./messages.js";

/** One write of a key. It is visible to reads at the revisions from `main` up to, but not including, `until`. */
export interface Version {
  readonly item: KeyItem | undefined;
  /** Shared by the index, the history and every response, so it must not be changed. */
  readonly kv: KeyValue;
  readonly deleted: boolean;
  readonly main: number;
  readonly sub: number;
  until: number;
  /** The entry that this write replaced, until a compaction removes the need for it. */
  previous: KeyValue | undefined;
  /** Whether the backend file has this version. */
  saved: boolean;
  dropped: boolean;
}

export interface KeyItem {
  /** The key as latin1 text, which sorts like its bytes. */
  readonly id: string;
  readonly versions: Version[];
  /** Compacted versions at the start of `versions`. They are removed together when there are many. */
  stale: number;
  live: boolean;
  chunk: Chunk;
}

interface Chunk {
  items: KeyItem[];
  live: number;
  /** The last revision that added or removed a live key. Value updates do not change the count. */
  liveSince: number;
  /** Reuse one older count while a reader pages through the same revision. */
  historical?: { revision: number; count: number };
}
interface Position { chunk: number; item: number }

const MAX_CHUNK = 512;

export function keyId(key: Uint8Array): string {
  return (Buffer.isBuffer(key) ? key : Buffer.from(key.buffer, key.byteOffset, key.length)).toString("latin1");
}

export function visibleAt(item: KeyItem, revision: number): Version | undefined {
  const versions = item.versions;
  let low = 0, high = versions.length;
  while (low < high) {
    const middle = (low + high) >>> 1;
    if (versions[middle]!.main <= revision) low = middle + 1; else high = middle;
  }
  const version = versions[low - 1];
  return version && !version.deleted ? version : undefined;
}

/** The keys in order, in blocks that know how many of their keys exist, so that counting does not visit every key. */
export class KeyIndex {
  private chunks: Chunk[] = [];
  live = 0;

  private position(id: string): Position {
    const chunks = this.chunks;
    let low = 0, high = chunks.length;
    while (low < high) {
      const middle = (low + high) >>> 1, items = chunks[middle]!.items;
      if (items[items.length - 1]!.id < id) low = middle + 1; else high = middle;
    }
    const chunk = low, items = chunks[chunk]?.items;
    if (!items) return { chunk, item: 0 };
    low = 0; high = items.length;
    while (low < high) {
      const middle = (low + high) >>> 1;
      if (items[middle]!.id < id) low = middle + 1; else high = middle;
    }
    return { chunk, item: low };
  }

  find(id: string): KeyItem | undefined {
    const { chunk, item } = this.position(id), found = this.chunks[chunk]?.items[item];
    return found?.id === id ? found : undefined;
  }

  insert(id: string): KeyItem {
    let { chunk: at, item } = this.position(id);
    if (at === this.chunks.length) {
      const last = this.chunks[at - 1];
      if (last && last.items.length < MAX_CHUNK) { at--; item = last.items.length; }
      else this.chunks.push({ items: [], live: 0, liveSince: 0 });
    }
    const chunk = this.chunks[at]!, added: KeyItem = { id, versions: [], stale: 0, live: false, chunk };
    if (item === chunk.items.length) chunk.items.push(added); else chunk.items.splice(item, 0, added);
    if (chunk.items.length > MAX_CHUNK) {
      const right: Chunk = { items: chunk.items.splice(MAX_CHUNK / 2), live: 0, liveSince: chunk.liveSince };
      delete chunk.historical;
      for (const moved of right.items) { moved.chunk = right; if (moved.live) right.live++; }
      chunk.live -= right.live;
      this.chunks.splice(at + 1, 0, right);
    }
    return added;
  }

  setLive(item: KeyItem, live: boolean): void {
    if (item.live === live) return;
    item.live = live;
    const latest = item.versions[item.versions.length - 1];
    if (latest) item.chunk.liveSince = latest.main;
    item.chunk.live += live ? 1 : -1;
    this.live += live ? 1 : -1;
  }

  remove(item: KeyItem): void {
    this.setLive(item, false);
    const at = this.position(item.id);
    if (this.chunks[at.chunk]?.items[at.item] !== item) return;
    item.chunk.items.splice(at.item, 1);
    if (!item.chunk.items.length) this.chunks.splice(at.chunk, 1);
  }

  /** Counts keys at a revision (zero for the latest), before filters and limits. */
  count(start: string, end?: string, revision = 0): number {
    if (end !== undefined && end <= start) return 0;
    const from = this.position(start), to = end === undefined ? { chunk: this.chunks.length, item: 0 } : this.position(end);
    let count = 0;
    for (let i = from.chunk; i <= to.chunk && i < this.chunks.length; i++) {
      const chunk = this.chunks[i]!, { items } = chunk;
      const first = i === from.chunk ? from.item : 0, last = i === to.chunk ? to.item : items.length;
      const whole = first === 0 && last === items.length;
      if (!revision || revision >= chunk.liveSince) {
        if (whole) count += chunk.live;
        else for (let j = first; j < last; j++) if (items[j]!.live) count++;
      } else if (whole && chunk.historical?.revision === revision) {
        count += chunk.historical.count;
      } else {
        let visible = 0;
        for (let j = first; j < last; j++) if (visibleAt(items[j]!, revision)) visible++;
        // Later writes cannot change a past count. Only splitting moves keys between chunks.
        if (whole) chunk.historical = { revision, count: visible };
        count += visible;
      }
    }
    return count;
  }

  /** Visits the keys from `start` up to `end` in order, until `visit` returns false. */
  scan(start: string, end: string | undefined, visit: (item: KeyItem) => boolean | void): void {
    const from = this.position(start);
    for (let i = from.chunk; i < this.chunks.length; i++) {
      const { items } = this.chunks[i]!;
      for (let j = i === from.chunk ? from.item : 0; j < items.length; j++) {
        const item = items[j]!;
        if (end !== undefined && item.id >= end || visit(item) === false) return;
      }
    }
  }

  /** Walks the same half-open interval as scan, starting just before the exclusive end. */
  scanReverse(start: string, end: string | undefined, visit: (item: KeyItem) => boolean | void): void {
    const to = end === undefined ? { chunk: this.chunks.length, item: 0 } : this.position(end);
    for (let i = to.item ? to.chunk : to.chunk - 1; i >= 0; i--) {
      const { items } = this.chunks[i]!;
      for (let j = (i === to.chunk ? to.item : items.length) - 1; j >= 0; j--) {
        const item = items[j]!;
        if (item.id < start || visit(item) === false) return;
      }
    }
  }
}
