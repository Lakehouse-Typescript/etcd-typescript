import { closeSync, fdatasync, fdatasyncSync, fstatSync, fsyncSync, openSync, read, readSync, writev, writevSync } from "node:fs";
import { Freelist, type FreelistType } from "./bolt-freelist.js";
import {
  BRANCH, BUCKET_HEADER, ELEMENT, FREELIST, LEAF, NO_FREELIST, PAGE_HEADER, decodeEntries, decodeRefs, encodeBranch, encodeInlineBucket,
  encodeLeaf, encodeMeta, entrySize, readMeta, refSize, splitItems, type BoltEntry, type BoltMeta, type BoltRef,
} from "./bolt-page.js";

/** A new value for a key, or its deletion when `value` is missing. */
export interface BoltChange { key: Buffer; value?: Buffer; bucket?: boolean }
/** The changes of one bucket, sorted by key and without duplicates. `fill` is the part of a page to use when it splits. */
export interface BucketChanges { name: string; changes: readonly BoltChange[]; fill?: number }

interface LeafNode { leaf: true; items: BoltEntry[]; bytes: number }
interface BranchNode { leaf: false; items: Child[]; bytes: number }
type Node = LeafNode | BranchNode;
/** A page on disk has an ID. A changed page has its new contents, and gets an ID when the whole tree is known. */
type Child = { key: Buffer; id: number; node?: undefined } | { key: Buffer; id?: undefined; node: Node };
interface PageWrite { id: number; data: Buffer }
interface Transaction { meta: BoltMeta; writes: PageWrite[]; freed: Array<[number, number]> }

const EMPTY = Buffer.alloc(0);
const MAX_DEPTH = 64;
const WRITE_BATCH = 512;

function leafNode(items: BoltEntry[]): LeafNode {
  let bytes = PAGE_HEADER;
  for (const item of items) bytes += entrySize(item);
  return { leaf: true, items, bytes };
}
function branchNode(items: Child[]): BranchNode {
  let bytes = PAGE_HEADER;
  for (const item of items) bytes += refSize(item);
  return { leaf: false, items, bytes };
}
function dirty(node: Node): Child { return { key: node.items[0]?.key ?? EMPTY, node }; }

function lowerBound(changes: readonly BoltChange[], key: Buffer, low: number, high: number): number {
  while (low < high) {
    const middle = (low + high) >>> 1;
    if (Buffer.compare(changes[middle]!.key, key) < 0) low = middle + 1; else high = middle;
  }
  return low;
}

/** An open snapshot of the database file. Its pages stay in place until `close()`. */
export interface BoltView { readonly size: number; read(offset: number, length: number): Promise<Buffer>; close(): void }

/**
 * A bbolt file that is changed in place, the way etcd does it: a transaction writes the changed pages to free places,
 * and then one of the two meta pages, so a crash leaves the previous state intact. After a failed commit the file has
 * to be opened again.
 */
export class BoltDb {
  private readonly fd: number;
  private meta: BoltMeta;
  private readonly free: Freelist;
  private readonly pending: Array<{ tx: bigint; spans: Array<[number, number]>; pages: number }> = [];
  private pendingPages = 0;
  private readonly readers = new Map<bigint, number>();
  private writing = false;
  private closing = false;
  private closed = false;
  private failed = false;
  private operations = 0;
  /** Pages of a stored list of free pages. They stay in place until this list is no longer in use. */
  private storedFreelist: [number, number] | undefined;

  /** Opens a file and passes all its entries to `visit`, in the order of their keys. */
  constructor(path: string, visit: (bucket: string, entry: BoltEntry) => void, freelistType: FreelistType = "map",
    private unsafeNoFsync = false, lock?: (fd: number) => void) {
    this.fd = openSync(path, "r+");
    this.free = new Freelist(freelistType);
    try {
      lock?.(this.fd);
      const size = fstatSync(this.fd).size;
      this.meta = readMeta((offset, length) => this.readAt(offset, Math.min(length, size - offset)), size);
      const used = new Uint8Array(this.meta.high);
      used[0] = 1; used[1] = 1;
      if (this.meta.freelist !== NO_FREELIST) {
        const { pageSize, high } = this.meta, start = Number(this.meta.freelist);
        const header = start >= 2 && start < high ? this.readAt(start * pageSize, PAGE_HEADER) : undefined;
        if (!header || header.readUInt16LE(8) !== FREELIST || start + header.readUInt32LE(12) >= high) throw new Error("Invalid Bolt freelist");
        this.storedFreelist = [start, 1 + header.readUInt32LE(12)];
        used.fill(1, start, start + this.storedFreelist[1]);
      }
      this.walk(this.meta.root, used, 0, (root) => {
        if (!root.bucket) throw new Error("Invalid Bolt bucket");
        const name = root.key.toString(), id = this.bucketRoot(root.value);
        if (id) this.walk(id, used, 0, (entry) => visit(name, entry));
        else for (const entry of decodeEntries(root.value.subarray(BUCKET_HEADER))) visit(name, entry);
      });
      for (let page = 2, start = 0; page <= used.length; page++) {
        if (page < used.length && !used[page]) { start ||= page; continue; }
        if (start) { this.free.release(start, page - start); start = 0; }
      }
    } catch (error) { closeSync(this.fd); throw error; }
  }

  get size(): { total: number; used: number } {
    const { high, pageSize } = this.meta;
    return { total: high * pageSize, used: (high - this.free.count - this.pendingPages) * pageSize };
  }

  private bucketRoot(value: Buffer): number {
    if (value.length < BUCKET_HEADER) throw new Error("Invalid Bolt bucket");
    const id = Number(value.readBigUInt64LE(0));
    if (!id && value.length < BUCKET_HEADER + PAGE_HEADER) throw new Error("Invalid Bolt bucket");
    return id;
  }

  private readAt(offset: number, length: number): Buffer {
    const data = Buffer.allocUnsafeSlow(length);
    let done = 0;
    while (done < length) {
      const count = readSync(this.fd, data, done, length - done, offset + done);
      if (!count) throw new Error("Bolt database is truncated");
      done += count;
    }
    return data;
  }

  private page(id: number): Buffer {
    const { pageSize, high } = this.meta;
    if (!Number.isSafeInteger(id) || id < 2 || id >= high) throw new Error("Invalid Bolt page reference");
    const first = this.readAt(id * pageSize, pageSize), overflow = first.readUInt32LE(12);
    if (first.readBigUInt64LE(0) !== BigInt(id)) throw new Error("Invalid Bolt page ID");
    if (id + overflow >= high) throw new Error("Invalid Bolt page size");
    const type = first.readUInt16LE(8);
    if (type !== BRANCH && type !== LEAF) throw new Error("Invalid Bolt page type");
    return overflow ? Buffer.concat([first, this.readAt((id + 1) * pageSize, overflow * pageSize)]) : first;
  }

  private walk(id: number, used: Uint8Array, depth: number, visit: (entry: BoltEntry) => void): void {
    if (depth > MAX_DEPTH) throw new Error("Invalid Bolt tree depth");
    const page = this.page(id), count = page.length / this.meta.pageSize;
    for (let i = id; i < id + count; i++) {
      if (used[i]) throw new Error("Overlapping Bolt pages");
      used[i] = 1;
    }
    if (page.readUInt16LE(8) === LEAF) for (const entry of decodeEntries(page)) visit(entry);
    else for (const { id: child } of decodeRefs(page)) this.walk(child, used, depth + 1, visit);
  }

  private *leaves(id: number, depth = 0): Generator<BoltEntry[]> {
    if (depth > MAX_DEPTH) throw new Error("Invalid Bolt tree depth");
    const page = this.page(id);
    if (page.readUInt16LE(8) === LEAF) yield decodeEntries(page);
    else for (const { id: child } of decodeRefs(page)) yield* this.leaves(child, depth + 1);
  }

  /** Iterates over the pages of a bucket. Only call it while no commit runs. */
  *bucket(name: string): Generator<BoltEntry[]> {
    for (const { name: found, id, value } of this.buckets()) {
      if (found !== name) continue;
      if (id) yield* this.leaves(id); else yield decodeEntries(value.subarray(BUCKET_HEADER));
    }
  }

  private *buckets(): Generator<{ name: string; id: number; value: Buffer }> {
    for (const entries of this.leaves(this.meta.root)) {
      for (const { key, value } of entries) yield { name: key.toString(), id: this.bucketRoot(value), value };
    }
  }

  bucketNames(): string[] { return [...this.buckets()].map(({ name }) => name); }

  // Changing the tree.

  private readNode(id: number): { node: Node; pages: number } {
    const page = this.page(id);
    const items = page.readUInt16LE(8) === LEAF ? leafNode(decodeEntries(page)) : branchNode(decodeRefs(page));
    return { node: items, pages: page.length / this.meta.pageSize };
  }

  private split(node: Node, fill: number): Node[] {
    const { pageSize } = this.meta;
    if (node.leaf) return splitItems(node.items, entrySize, 1, pageSize, fill).map(leafNode);
    return splitItems(node.items, refSize, 2, pageSize, fill).map(branchNode);
  }

  private updateLeaf(node: LeafNode, changes: readonly BoltChange[], from: number, to: number): { items: BoltEntry[]; unchanged: number } {
    const items: BoltEntry[] = [], old = node.items;
    let position = 0, unchanged = -1;
    for (let i = from; i < to; i++) {
      const { key, value, bucket = false } = changes[i]!;
      let order = 1;
      while (position < old.length && (order = Buffer.compare(old[position]!.key, key)) < 0) items.push(old[position++]!);
      const exists = position < old.length && order === 0, previous = exists ? old[position++]! : undefined;
      if (previous && value && previous.value.equals(value) || !previous && !value) {
        if (previous) items.push(previous);
        continue;
      }
      if (unchanged < 0) unchanged = items.length;
      if (value) items.push({ key, value, bucket: previous?.bucket ?? bucket });
    }
    while (position < old.length) items.push(old[position++]!);
    return { items, unchanged: unchanged < 0 ? items.length : unchanged };
  }

  private update(tx: Transaction, id: number, changes: readonly BoltChange[], from: number, to: number, fill: number): Child[] {
    const { node, pages } = this.readNode(id), key = node.items[0]?.key ?? EMPTY;
    if (node.leaf) {
      const { items, unchanged } = this.updateLeaf(node, changes, from, to);
      if (unchanged === items.length && items.length === node.items.length) return [{ key, id }];
      const nodes = this.split(leafNode(items), fill);
      // Appending after a full page leaves that page alone.
      if (nodes.length > 1 && nodes[0]!.items.length === node.items.length && unchanged >= node.items.length) {
        return [{ key, id }, ...nodes.slice(1).map(dirty)];
      }
      tx.freed.push([id, pages]);
      return nodes.map(dirty);
    }
    const children: Child[] = [];
    let position = from, changed = false;
    for (let i = 0; i < node.items.length; i++) {
      const ref = node.items[i]!, next = node.items[i + 1];
      const end = position === to ? to : next ? lowerBound(changes, next.key, position, to) : to;
      if (end === position) { children.push(ref); continue; }
      const updated = this.update(tx, ref.id!, changes, position, end, fill);
      position = end;
      if (updated.length === 1 && updated[0]!.id === ref.id) children.push(ref);
      else { changed = true; for (const child of updated) children.push(child); }
    }
    if (!changed) return [{ key, id }];
    tx.freed.push([id, pages]);
    return this.split(branchNode(this.balance(tx, children, fill)), fill).map(dirty);
  }

  /** Joins pages that became small with a neighbour, as bbolt does after deletions. A branch page needs two children. */
  private balance(tx: Transaction, children: readonly Child[], fill: number): Child[] {
    const { pageSize } = this.meta, result: Child[] = [];
    const incomplete = ({ node }: Child) => node !== undefined && !node.leaf && node.items.length < 2;
    const small = (child: Child) => child.node !== undefined && (child.node.bytes < pageSize / 4 || incomplete(child));
    const bytes = (child: Child) => child.id === undefined ? child.node.bytes : this.occupied(child.id);
    for (const child of children) {
      const previous = result.at(-1);
      if (!previous || !small(child) && !small(previous) ||
        !incomplete(child) && !incomplete(previous) && bytes(previous) + bytes(child) - PAGE_HEADER > pageSize) {
        result.push(child); continue;
      }
      result.pop();
      const left = this.open(tx, previous), right = this.open(tx, child);
      if (left.leaf && right.leaf) {
        for (const node of this.split(leafNode([...left.items, ...right.items]), fill)) result.push(dirty(node));
      } else if (!left.leaf && !right.leaf) {
        const items = this.balance(tx, [...left.items, ...right.items], fill);
        for (const node of this.split(branchNode(items), fill)) result.push(dirty(node));
      } else throw new Error("Invalid Bolt tree depth");
    }
    return result;
  }

  private open(tx: Transaction, child: Child): Node {
    if (child.node) return child.node;
    const { node, pages } = this.readNode(child.id);
    tx.freed.push([child.id, pages]);
    return node;
  }

  /** Bytes in use on a page, read from its last element. Pages with overflow count as full. */
  private occupied(id: number): number {
    const { pageSize } = this.meta, page = this.readAt(id * pageSize, pageSize), count = page.readUInt16LE(10);
    if (page.readUInt32LE(12) || !count) return pageSize;
    const element = PAGE_HEADER + (count - 1) * ELEMENT;
    return page.readUInt16LE(8) === LEAF
      ? element + page.readUInt32LE(element + 4) + page.readUInt32LE(element + 8) + page.readUInt32LE(element + 12)
      : element + page.readUInt32LE(element) + page.readUInt32LE(element + 4);
  }

  private writeNode(tx: Transaction, node: Node): number {
    const { pageSize } = this.meta, pages = Math.max(1, Math.ceil(node.bytes / pageSize));
    const refs = node.leaf ? undefined : node.items.map((child): BoltRef =>
      ({ key: child.key, id: child.node ? this.writeNode(tx, child.node) : child.id }));
    let id = this.free.allocate(pages);
    if (!id) { id = tx.meta.high; tx.meta.high += pages; }
    tx.writes.push({ id, data: node.leaf ? encodeLeaf(id, node.items, node.bytes, pageSize) : encodeBranch(id, refs!, node.bytes, pageSize) });
    return id;
  }

  private updateTree(tx: Transaction, children: Child[], fill: number): Child {
    while (children.length > 1) {
      const level = this.balance(tx, children, fill);
      children = level.length === 1 ? level : this.split(branchNode(level), fill).map(dirty);
    }
    let root = children[0] ?? dirty(leafNode([]));
    // A branch that lost all children but one is replaced by that child.
    while (root.node && !root.node.leaf && root.node.items.length === 1) root = root.node.items[0]!;
    return root;
  }

  private prepare(buckets: readonly BucketChanges[]): Transaction {
    if (this.writing || this.closing || this.failed) throw new Error(this.failed ? "Bolt database failed" : "Bolt database is busy");
    this.failed = true;
    this.releasePending();
    const tx: Transaction = { meta: { ...this.meta, tx: this.meta.tx + 1n, freelist: NO_FREELIST }, writes: [], freed: [] };
    const roots = new Map([...this.buckets()].map(({ name, id, value }) => [name, { id, value }]));
    const updated: BoltChange[] = [];
    for (const { name, changes, fill = 0.5 } of buckets) {
      const existing = roots.get(name);
      if (existing && !changes.length) continue;
      const sequence = existing?.value.readBigUInt64LE(8) ?? 0n;
      let children: Child[];
      if (existing?.id) {
        children = this.update(tx, existing.id, changes, 0, changes.length, fill);
        if (children.length === 1 && children[0]!.id === existing.id) continue;
      } else {
        const old = leafNode(existing ? decodeEntries(existing.value.subarray(BUCKET_HEADER)) : []);
        const { items, unchanged } = this.updateLeaf(old, changes, 0, changes.length);
        if (existing && unchanged === items.length && items.length === old.items.length) continue;
        children = this.split(leafNode(items), fill).map(dirty);
      }
      const root = this.updateTree(tx, children, fill);
      let value: Buffer;
      if (root.node?.leaf && root.node.bytes <= this.meta.pageSize / 4) value = encodeInlineBucket(root.node.items, root.node.bytes, sequence);
      else {
        value = Buffer.alloc(BUCKET_HEADER);
        value.writeBigUInt64LE(BigInt(root.node ? this.writeNode(tx, root.node) : root.id));
        value.writeBigUInt64LE(sequence, 8);
      }
      updated.push({ key: Buffer.from(name), value, bucket: true });
    }
    if (updated.length) {
      updated.sort((a, b) => Buffer.compare(a.key, b.key));
      const root = this.updateTree(tx, this.update(tx, this.meta.root, updated, 0, updated.length, 0.5), 0.5);
      tx.meta.root = root.node ? this.writeNode(tx, root.node) : root.id;
      if (this.storedFreelist) tx.freed.push(this.storedFreelist);
    }
    return tx;
  }

  private releasePending(): void {
    let oldest: bigint | undefined;
    for (const tx of this.readers.keys()) if (oldest === undefined || tx < oldest) oldest = tx;
    while (this.pending.length && (oldest === undefined || this.pending[0]!.tx <= oldest)) {
      const { spans, pages } = this.pending.shift()!;
      this.pendingPages -= pages;
      for (const [start, length] of spans) this.free.release(start, length);
    }
  }

  /** Joins neighbouring pages, so that one call writes them. */
  private runs(tx: Transaction): Array<{ offset: number; buffers: Buffer[]; bytes: number }> {
    const result: Array<{ offset: number; buffers: Buffer[]; bytes: number }> = [];
    tx.writes.sort((a, b) => a.id - b.id);
    for (const { id, data } of tx.writes) {
      const offset = id * this.meta.pageSize, last = result.at(-1);
      if (last && last.offset + last.bytes === offset && last.buffers.length < WRITE_BATCH) { last.buffers.push(data); last.bytes += data.length; }
      else result.push({ offset, buffers: [data], bytes: data.length });
    }
    return result;
  }

  private finish(tx: Transaction): void {
    this.failed = false;
    if (!tx.writes.length) return;
    this.meta = tx.meta;
    this.storedFreelist = undefined;
    if (!tx.freed.length) return;
    let pages = 0;
    for (const [, length] of tx.freed) pages += length;
    this.pending.push({ tx: tx.meta.tx, spans: tx.freed, pages });
    this.pendingPages += pages;
  }

  /** Writes the changes and waits for the disk without returning to the event loop. */
  commitSync(buckets: readonly BucketChanges[]): void {
    const tx = this.prepare(buckets);
    if (!tx.writes.length) { this.finish(tx); return; }
    for (const { offset, buffers, bytes } of this.runs(tx)) this.writeSync(buffers, offset, bytes);
    if (!this.unsafeNoFsync) fdatasyncSync(this.fd);
    const slot = Number(tx.meta.tx % 2n);
    this.writeSync([encodeMeta(tx.meta, slot)], slot * tx.meta.pageSize, tx.meta.pageSize);
    if (!this.unsafeNoFsync) fsyncSync(this.fd);
    this.finish(tx);
  }

  /** Collects the changes at once, and writes them in the background. Only one commit can run at a time. */
  async commit(buckets: readonly BucketChanges[]): Promise<void> {
    const tx = this.prepare(buckets);
    if (!tx.writes.length) { this.finish(tx); return; }
    this.writing = true;
    this.operations++;
    try {
      for (const { offset, buffers, bytes } of this.runs(tx)) await this.write(buffers, offset, bytes);
      if (!this.unsafeNoFsync) await this.sync();
      const slot = Number(tx.meta.tx % 2n);
      await this.write([encodeMeta(tx.meta, slot)], slot * tx.meta.pageSize, tx.meta.pageSize);
      if (!this.unsafeNoFsync) await this.sync();
      this.finish(tx);
    } finally { this.writing = false; this.release(); }
  }

  /** Ends a copy that was written without waiting for the disk. From now on commits wait for it, unless `unsafeNoFsync` is set. */
  finishCopy(unsafeNoFsync: boolean): void {
    if (!unsafeNoFsync) fsyncSync(this.fd);
    this.unsafeNoFsync = unsafeNoFsync;
  }

  private writeSync(buffers: Buffer[], offset: number, bytes: number): void {
    const written = writevSync(this.fd, buffers, offset);
    if (written < bytes) {
      const rest = Buffer.concat(buffers, bytes).subarray(written);
      if (!written) throw new Error("Bolt write failed");
      this.writeSync([rest], offset + written, rest.length);
    }
  }

  private async write(buffers: Buffer[], offset: number, bytes: number): Promise<void> {
    const written = await this.operation<number>((done) => writev(this.fd, buffers, offset, done));
    if (written === bytes) return;
    if (!written) throw new Error("Bolt write failed");
    const rest = Buffer.concat(buffers, bytes).subarray(written);
    await this.write([rest], offset + written, rest.length);
  }

  private sync(): Promise<void> { return this.operation<void>((done) => fdatasync(this.fd, done)); }

  private operation<T>(start: (done: (error: Error | null, value?: T) => void) => void): Promise<T> {
    this.operations++;
    return new Promise<T>((resolve, reject) => {
      start((error, value) => { this.release(); if (error) reject(error); else resolve(value as T); });
    });
  }

  private release(): void {
    this.operations--;
    if (this.closing && !this.operations && !this.closed) { this.closed = true; closeSync(this.fd); }
  }

  /** Keeps the current state readable while later commits run. */
  view(): BoltView {
    const meta = this.meta, { pageSize } = meta;
    const head = Buffer.concat([encodeMeta(meta, 0), encodeMeta({ ...meta, tx: meta.tx - 1n }, 1)]);
    this.readers.set(meta.tx, (this.readers.get(meta.tx) ?? 0) + 1);
    this.operations++;
    let open = true;
    return {
      size: meta.high * pageSize,
      read: async (offset, length) => {
        const data = Buffer.allocUnsafeSlow(length);
        let done = offset < head.length ? head.copy(data, 0, offset) : 0;
        while (done < length) {
          const count = await this.operation<number>((finish) => read(this.fd, data, done, length - done, offset + done, finish));
          if (!count) throw new Error("Bolt database is truncated");
          done += count;
        }
        return data;
      },
      close: () => {
        if (!open) return;
        open = false;
        const count = this.readers.get(meta.tx)! - 1;
        if (count) this.readers.set(meta.tx, count); else this.readers.delete(meta.tx);
        this.release();
      },
    };
  }

  get busy(): boolean { return this.writing; }

  /** Closes the file, after the last reader when a snapshot is still open. */
  close(): void {
    if (this.closing) return;
    this.closing = true;
    this.operations++;
    this.release();
  }
}
