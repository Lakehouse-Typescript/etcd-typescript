const MAGIC = 0xed0cdaed;
const PAGE_HEADER = 16;
const BUCKET_HEADER = 16;
const NO_FREELIST = (1n << 64n) - 1n;

export interface BoltEntry { key: Buffer; value: Buffer; bucket: boolean }
export type FreelistType = "array" | "map";

function* freePages(type: FreelistType, first: number, end: number): Generator<number> {
  if (type === "array") {
    const pages = [2];
    for (let page = first; page < end; page++) pages.push(page);
    yield* pages;
  } else {
    const spans = new Map([[2, 1], ...(first < end ? [[first, end - first] as const] : [])]);
    for (const [start, length] of spans) for (let page = start; page < start + length; page++) yield page;
  }
}

function fnv64(data: Buffer): bigint {
  let hash = 0xcbf29ce484222325n;
  for (const byte of data) hash = BigInt.asUintN(64, (hash ^ BigInt(byte)) * 0x100000001b3n);
  return hash;
}

export class BoltReader {
  private readonly pageSize: number;
  private readonly root: number;
  private readonly highWater: number;
  private readonly freelist: bigint;

  constructor(private readonly data: Buffer) {
    if (data.length < 80) throw new Error("Invalid Bolt database");
    const sizes = [data.readUInt32LE(24), 1024, 2048, 4096, 8192, 16384, 32768, 65536];
    const candidates: Array<{ size: number; root: bigint; freelist: bigint; high: bigint; tx: bigint }> = [];
    for (const size of new Set(sizes)) {
      if (size < 1024 || size > 65536 || (size & (size - 1)) !== 0) continue;
      for (const offset of [0, size]) {
        if (offset + 80 > data.length || data.readUInt16LE(offset + 8) !== 4 ||
          data.readUInt32LE(offset + 16) !== MAGIC || data.readUInt32LE(offset + 20) !== 2 ||
          data.readUInt32LE(offset + 24) !== size) continue;
        const checksum = data.readBigUInt64LE(offset + 72);
        if (checksum !== fnv64(data.subarray(offset + 16, offset + 72))) continue;
        const root = data.readBigUInt64LE(offset + 32), high = data.readBigUInt64LE(offset + 56);
        if (root < 2n || root >= high || high * BigInt(size) > BigInt(data.length)) continue;
        candidates.push({ size, root, high, freelist: data.readBigUInt64LE(offset + 48), tx: data.readBigUInt64LE(offset + 64) });
      }
    }
    candidates.sort((a, b) => a.tx < b.tx ? 1 : a.tx > b.tx ? -1 : 0);
    const meta = candidates[0];
    if (!meta) throw new Error("Invalid Bolt metadata");
    this.pageSize = meta.size;
    this.root = Number(meta.root);
    this.highWater = Number(meta.high);
    this.freelist = meta.freelist;
  }

  private entries(page: Buffer, seen: Set<number>, depth: number): BoltEntry[] {
    if (depth > 64 || page.length < PAGE_HEADER) throw new Error("Invalid Bolt page");
    const flags = page.readUInt16LE(8), count = page.readUInt16LE(10);
    if (PAGE_HEADER + count * 16 > page.length) throw new Error("Invalid Bolt page elements");
    const result: BoltEntry[] = [];
    for (let i = 0; i < count; i++) {
      const element = PAGE_HEADER + i * 16;
      if (flags === 1) {
        const child = Number(page.readBigUInt64LE(element + 8));
        for (const entry of this.pageEntries(child, seen, depth + 1)) result.push(entry);
      } else if (flags === 2) {
        const bucket = Boolean(page.readUInt32LE(element) & 1);
        const start = element + page.readUInt32LE(element + 4);
        const keySize = page.readUInt32LE(element + 8), valueSize = page.readUInt32LE(element + 12);
        if (!keySize || start < PAGE_HEADER + count * 16 || start + keySize + valueSize > page.length) {
          throw new Error("Invalid Bolt leaf element");
        }
        result.push({ key: Buffer.from(page.subarray(start, start + keySize)),
          value: Buffer.from(page.subarray(start + keySize, start + keySize + valueSize)), bucket });
      } else throw new Error("Invalid Bolt page type");
    }
    return result;
  }

  private page(id: number, seen: Set<number>): Buffer {
    if (!Number.isSafeInteger(id) || id < 2 || id >= this.highWater || seen.has(id)) throw new Error("Invalid Bolt page reference");
    const offset = id * this.pageSize;
    if (this.data.readBigUInt64LE(offset) !== BigInt(id)) throw new Error("Invalid Bolt page ID");
    const count = this.data.readUInt32LE(offset + 12) + 1, end = offset + count * this.pageSize;
    if (end > this.highWater * this.pageSize) throw new Error("Invalid Bolt page size");
    for (let i = 0; i < count; i++) {
      if (seen.has(id + i)) throw new Error("Overlapping Bolt pages");
      seen.add(id + i);
    }
    return this.data.subarray(offset, end);
  }

  private pageEntries(id: number, seen: Set<number>, depth: number): BoltEntry[] {
    return this.entries(this.page(id, seen), seen, depth);
  }

  size(): { total: number; used: number } {
    const seen = new Set([0, 1]);
    const visit = (id: number, depth: number): void => {
      if (depth > 64) throw new Error("Invalid Bolt bucket depth");
      const page = this.page(id, seen), flags = page.readUInt16LE(8), count = page.readUInt16LE(10);
      if ((flags !== 1 && flags !== 2) || PAGE_HEADER + count * 16 > page.length) throw new Error("Invalid Bolt page");
      for (let i = 0; i < count; i++) {
        const element = PAGE_HEADER + i * 16;
        if (flags === 1) visit(Number(page.readBigUInt64LE(element + 8)), depth + 1);
        else if (page.readUInt32LE(element) & 1) {
          const start = element + page.readUInt32LE(element + 4) + page.readUInt32LE(element + 8);
          if (page.readUInt32LE(element + 12) < BUCKET_HEADER || start + BUCKET_HEADER > page.length) throw new Error("Invalid Bolt bucket");
          const root = page.readBigUInt64LE(start);
          if (root !== 0n) visit(Number(root), depth + 1);
        }
      }
    };
    visit(this.root, 0);
    if (this.freelist !== NO_FREELIST) {
      const page = this.page(Number(this.freelist), seen);
      if (page.readUInt16LE(8) !== 0x10) throw new Error("Invalid Bolt freelist");
    }
    return { total: this.highWater * this.pageSize, used: seen.size * this.pageSize };
  }

  bucket(name: string): BoltEntry[] {
    const root = this.pageEntries(this.root, new Set(), 0);
    const entry = root.find((item) => item.key.equals(Buffer.from(name)));
    if (!entry) return [];
    if (!entry.bucket || entry.value.length < BUCKET_HEADER) throw new Error("Invalid Bolt bucket");
    const id = entry.value.readBigUInt64LE(0);
    return id === 0n ? this.entries(entry.value.subarray(BUCKET_HEADER), new Set(), 0)
      : this.pageEntries(Number(id), new Set(), 0);
  }

  bucketNames(): string[] {
    return this.pageEntries(this.root, new Set(), 0).filter((entry) => entry.bucket).map((entry) => entry.key.toString());
  }
}

interface ChildPage { key: Buffer; id: number }

export function writeBolt(buckets: ReadonlyMap<string, readonly BoltEntry[]>, minimumSize = 0, freelistType: FreelistType = "map"): Buffer {
  const size = 4096;
  const pages = [Buffer.alloc(size), Buffer.alloc(size), Buffer.alloc(size)];
  pages[2]!.writeBigUInt64LE(2n, 0);
  pages[2]!.writeUInt16LE(0x10, 8);
  let next = 3;
  const page = (items: readonly BoltEntry[] | readonly ChildPage[], branch: boolean): ChildPage => {
    const bytes = PAGE_HEADER + items.length * 16 + items.reduce((n, item) => n + item.key.length +
      ("value" in item ? item.value.length : 0), 0);
    const count = Math.ceil(bytes / size), id = next;
    if (items.length > 65535 || count > 0xffffffff) throw new Error("Bolt page is too large");
    const output = Buffer.alloc(count * size);
    output.writeBigUInt64LE(BigInt(id), 0);
    output.writeUInt16LE(branch ? 1 : 2, 8);
    output.writeUInt16LE(items.length, 10);
    output.writeUInt32LE(count - 1, 12);
    let cursor = PAGE_HEADER + items.length * 16;
    for (const [i, item] of items.entries()) {
      const element = PAGE_HEADER + i * 16;
      if (branch && "id" in item) {
        output.writeUInt32LE(cursor - element, element);
        output.writeUInt32LE(item.key.length, element + 4);
        output.writeBigUInt64LE(BigInt(item.id), element + 8);
      } else if ("value" in item) {
        output.writeUInt32LE(item.bucket ? 1 : 0, element);
        output.writeUInt32LE(cursor - element, element + 4);
        output.writeUInt32LE(item.key.length, element + 8);
        output.writeUInt32LE(item.value.length, element + 12);
      } else throw new Error("Invalid Bolt page item");
      cursor += item.key.copy(output, cursor);
      if ("value" in item) cursor += item.value.copy(output, cursor);
    }
    pages.push(output);
    next += count;
    return { key: items[0]?.key ?? Buffer.alloc(0), id };
  };
  const groups = <T extends { key: Buffer; value?: Buffer }>(items: readonly T[], minimum: number): T[][] => {
    const result: T[][] = [];
    let group: T[] = [], bytes = PAGE_HEADER;
    for (const item of items) {
      const length = 16 + item.key.length + (item.value?.length ?? 0);
      if (group.length >= minimum && (bytes + length > size * 0.8 || group.length >= 65535)) {
        result.push(group); group = []; bytes = PAGE_HEADER;
      }
      group.push(item); bytes += length;
    }
    if (group.length) result.push(group);
    return result;
  };
  const tree = (entries: BoltEntry[]): number => {
    entries.sort((a, b) => Buffer.compare(a.key, b.key));
    for (let i = 0; i < entries.length; i++) {
      if (!entries[i]!.key.length || i > 0 && entries[i - 1]!.key.equals(entries[i]!.key)) throw new Error("Invalid Bolt key");
    }
    let level = entries.length ? groups(entries, 1).map((group) => page(group, false)) : [page([], false)];
    while (level.length > 1) level = groups(level, 2).map((group) => page(group, true));
    return level[0]!.id;
  };
  const roots: BoltEntry[] = [];
  for (const [name, entries] of buckets) {
    const root = tree([...entries]);
    const value = Buffer.alloc(BUCKET_HEADER);
    value.writeBigUInt64LE(BigInt(root));
    roots.push({ key: Buffer.from(name), value, bucket: true });
  }
  const root = tree(roots);
  let freelist = 2;
  const minimumPages = Math.ceil(minimumSize / size);
  if (!Number.isSafeInteger(minimumPages) || minimumPages < 0) throw new Error("Invalid Bolt size");
  if (minimumPages > next) {
    freelist = next;
    const maximumFree = minimumPages - next;
    const listPages = Math.ceil((PAGE_HEADER + 8 * (maximumFree + (maximumFree >= 0xffff ? 1 : 0))) / size);
    const high = Math.max(minimumPages, next + listPages), freeCount = 1 + high - next - listPages;
    const list = Buffer.alloc(listPages * size);
    list.writeBigUInt64LE(BigInt(freelist), 0);
    list.writeUInt16LE(0x10, 8);
    list.writeUInt16LE(Math.min(freeCount, 0xffff), 10);
    list.writeUInt32LE(listPages - 1, 12);
    let offset = PAGE_HEADER;
    if (freeCount >= 0xffff) { list.writeBigUInt64LE(BigInt(freeCount), offset); offset += 8; }
    for (const id of freePages(freelistType, next + listPages, high)) {
      list.writeBigUInt64LE(BigInt(id), offset); offset += 8;
    }
    pages.push(list);
    if (high > next + listPages) pages.push(Buffer.alloc((high - next - listPages) * size));
    next = high;
  }
  for (let id = 0; id < 2; id++) {
    const meta = pages[id]!;
    meta.writeBigUInt64LE(BigInt(id), 0);
    meta.writeUInt16LE(4, 8);
    meta.writeUInt32LE(MAGIC, 16);
    meta.writeUInt32LE(2, 20);
    meta.writeUInt32LE(size, 24);
    meta.writeBigUInt64LE(BigInt(root), 32);
    meta.writeBigUInt64LE(BigInt(freelist), 48);
    meta.writeBigUInt64LE(BigInt(next), 56);
    meta.writeBigUInt64LE(BigInt(id === 0 ? 2 : 1), 64);
    meta.writeBigUInt64LE(fnv64(meta.subarray(16, 72)), 72);
  }
  return Buffer.concat(pages);
}
