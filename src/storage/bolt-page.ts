export const PAGE_HEADER = 16;
export const ELEMENT = 16;
export const BUCKET_HEADER = 16;
export const BOLT_MAGIC = 0xed0cdaed;
export const NO_FREELIST = (1n << 64n) - 1n;
export const BRANCH = 1, LEAF = 2, META = 4, FREELIST = 0x10;

export interface BoltEntry { key: Buffer; value: Buffer; bucket: boolean }
export interface BoltRef { key: Buffer; id: number }

export interface BoltMeta { pageSize: number; root: number; sequence: bigint; freelist: bigint; high: number; tx: bigint }

function fnv64(data: Buffer): bigint {
  let hash = 0xcbf29ce484222325n;
  for (const byte of data) hash = BigInt.asUintN(64, (hash ^ BigInt(byte)) * 0x100000001b3n);
  return hash;
}

export function encodeMeta(meta: BoltMeta, id: number): Buffer {
  const page = Buffer.alloc(meta.pageSize);
  page.writeBigUInt64LE(BigInt(id), 0);
  page.writeUInt16LE(META, 8);
  page.writeUInt32LE(BOLT_MAGIC, 16);
  page.writeUInt32LE(2, 20);
  page.writeUInt32LE(meta.pageSize, 24);
  page.writeBigUInt64LE(BigInt(meta.root), 32);
  page.writeBigUInt64LE(meta.sequence, 40);
  page.writeBigUInt64LE(meta.freelist, 48);
  page.writeBigUInt64LE(BigInt(meta.high), 56);
  page.writeBigUInt64LE(meta.tx, 64);
  page.writeBigUInt64LE(fnv64(page.subarray(16, 72)), 72);
  return page;
}

/** Finds the newest valid meta page. `read` returns fewer bytes at the end of the file. */
export function readMeta(read: (offset: number, length: number) => Buffer, fileSize: number): BoltMeta {
  if (fileSize < 80) throw new Error("Invalid Bolt database");
  const candidates: BoltMeta[] = [];
  const sizes = [read(0, 80).readUInt32LE(24), 1024, 2048, 4096, 8192, 16384, 32768, 65536];
  for (const size of new Set(sizes)) {
    if (size < 1024 || size > 65536 || (size & (size - 1)) !== 0) continue;
    for (const offset of [0, size]) {
      if (offset + 80 > fileSize) continue;
      const data = read(offset, 80);
      if (data.length < 80 || data.readUInt16LE(8) !== META || data.readUInt32LE(16) !== BOLT_MAGIC ||
        data.readUInt32LE(20) !== 2 || data.readUInt32LE(24) !== size ||
        data.readBigUInt64LE(72) !== fnv64(data.subarray(16, 72))) continue;
      const root = data.readBigUInt64LE(32), high = data.readBigUInt64LE(56);
      if (root < 2n || root >= high || high * BigInt(size) > BigInt(fileSize)) continue;
      candidates.push({ pageSize: size, root: Number(root), sequence: data.readBigUInt64LE(40), high: Number(high),
        freelist: data.readBigUInt64LE(48), tx: data.readBigUInt64LE(64) });
    }
  }
  candidates.sort((a, b) => a.tx < b.tx ? 1 : a.tx > b.tx ? -1 : 0);
  if (!candidates[0]) throw new Error("Invalid Bolt metadata");
  return candidates[0];
}

export function entrySize(entry: BoltEntry): number { return ELEMENT + entry.key.length + entry.value.length; }
export function refSize(ref: { key: Buffer }): number { return ELEMENT + ref.key.length; }

function pageHeader(page: Buffer, id: number, type: number, count: number, overflow: number): void {
  if (count > 65535 || overflow > 0xffffffff) throw new Error("Bolt page is too large");
  page.writeBigUInt64LE(BigInt(id), 0);
  page.writeUInt16LE(type, 8);
  page.writeUInt16LE(count, 10);
  page.writeUInt32LE(overflow, 12);
}

function writeEntries(output: Buffer, entries: readonly BoltEntry[]): void {
  let cursor = PAGE_HEADER + entries.length * ELEMENT;
  for (let i = 0; i < entries.length; i++) {
    const { key, value, bucket } = entries[i]!, element = PAGE_HEADER + i * ELEMENT;
    output.writeUInt32LE(bucket ? 1 : 0, element);
    output.writeUInt32LE(cursor - element, element + 4);
    output.writeUInt32LE(key.length, element + 8);
    output.writeUInt32LE(value.length, element + 12);
    output.set(key, cursor); cursor += key.length;
    output.set(value, cursor); cursor += value.length;
  }
}

export function encodeLeaf(id: number, entries: readonly BoltEntry[], bytes: number, pageSize: number): Buffer {
  const pages = Math.max(1, Math.ceil(bytes / pageSize)), output = Buffer.alloc(pages * pageSize);
  pageHeader(output, id, LEAF, entries.length, pages - 1);
  writeEntries(output, entries);
  return output;
}

/** A small bucket is stored in the entry of its parent, as a page without an ID. */
export function encodeInlineBucket(entries: readonly BoltEntry[], bytes: number, sequence: bigint): Buffer {
  const output = Buffer.alloc(BUCKET_HEADER + bytes), page = output.subarray(BUCKET_HEADER);
  output.writeBigUInt64LE(sequence, 8);
  pageHeader(page, 0, LEAF, entries.length, 0);
  writeEntries(page, entries);
  return output;
}

export function encodeBranch(id: number, refs: readonly BoltRef[], bytes: number, pageSize: number): Buffer {
  const pages = Math.ceil(bytes / pageSize), output = Buffer.alloc(pages * pageSize);
  pageHeader(output, id, BRANCH, refs.length, pages - 1);
  let cursor = PAGE_HEADER + refs.length * ELEMENT;
  for (let i = 0; i < refs.length; i++) {
    const { key, id: child } = refs[i]!, element = PAGE_HEADER + i * ELEMENT;
    output.writeUInt32LE(cursor - element, element);
    output.writeUInt32LE(key.length, element + 4);
    output.writeBigUInt64LE(BigInt(child), element + 8);
    output.set(key, cursor); cursor += key.length;
  }
  return output;
}

export function decodeEntries(page: Buffer): BoltEntry[] {
  const count = page.readUInt16LE(10), first = PAGE_HEADER + count * ELEMENT;
  if (first > page.length) throw new Error("Invalid Bolt page elements");
  const entries: BoltEntry[] = [];
  for (let i = 0; i < count; i++) {
    const element = PAGE_HEADER + i * ELEMENT, start = element + page.readUInt32LE(element + 4);
    const keySize = page.readUInt32LE(element + 8), valueSize = page.readUInt32LE(element + 12);
    if (!keySize || start < first || start + keySize + valueSize > page.length) throw new Error("Invalid Bolt leaf element");
    entries.push({ key: page.subarray(start, start + keySize),
      value: page.subarray(start + keySize, start + keySize + valueSize), bucket: Boolean(page.readUInt32LE(element) & 1) });
  }
  return entries;
}

export function decodeRefs(page: Buffer): BoltRef[] {
  const count = page.readUInt16LE(10), first = PAGE_HEADER + count * ELEMENT;
  if (!count || first > page.length) throw new Error("Invalid Bolt page elements");
  const refs: BoltRef[] = [];
  for (let i = 0; i < count; i++) {
    const element = PAGE_HEADER + i * ELEMENT, start = element + page.readUInt32LE(element), size = page.readUInt32LE(element + 4);
    if (start < first || start + size > page.length) throw new Error("Invalid Bolt branch element");
    refs.push({ key: page.subarray(start, start + size), id: Number(page.readBigUInt64LE(element + 8)) });
  }
  return refs;
}

/** Splits items over pages. Every group gets at least `minimum` items, because etcd rejects a branch page with one child. */
export function splitItems<T>(items: readonly T[], size: (item: T) => number, minimum: number, limit: number, fill: number): T[][] {
  let total = PAGE_HEADER;
  for (const item of items) total += size(item);
  if (total <= limit && items.length <= 65535) return items.length ? [items as T[]] : [];
  const threshold = limit * fill, groups: T[][] = [];
  let group: T[] = [], bytes = PAGE_HEADER;
  for (const item of items) {
    const length = size(item);
    if (group.length >= minimum && (bytes + length > threshold || group.length === 65535)) {
      groups.push(group); group = []; bytes = PAGE_HEADER;
    }
    group.push(item); bytes += length;
  }
  groups.push(group);
  const previous = groups.at(-2);
  while (previous && group.length < minimum) {
    if (previous.length > minimum) group.unshift(previous.pop()!);
    else { previous.push(...group); groups.pop(); break; }
  }
  return groups;
}
