export type FreelistType = "array" | "map";

/** Free pages as merged spans. `array` reuses the lowest fitting pages, `map` prefers a span of the exact size. */
export class Freelist {
  private readonly bySize = new Map<number, Set<number>>();
  private readonly starts = new Map<number, number>();
  private readonly ends = new Map<number, number>();
  private pages = 0;

  constructor(private readonly type: FreelistType = "map") {}

  get count(): number { return this.pages; }

  private insert(start: number, length: number): void {
    this.starts.set(start, length);
    this.ends.set(start + length - 1, length);
    let spans = this.bySize.get(length);
    if (!spans) this.bySize.set(length, spans = new Set());
    spans.add(start);
    this.pages += length;
  }

  private remove(start: number, length: number): void {
    this.starts.delete(start);
    this.ends.delete(start + length - 1);
    const spans = this.bySize.get(length)!;
    spans.delete(start);
    if (!spans.size) this.bySize.delete(length);
    this.pages -= length;
  }

  release(start: number, length: number): void {
    if (length < 1 || this.starts.has(start) || this.ends.has(start + length - 1)) throw new Error("Bolt page was freed twice");
    const before = this.ends.get(start - 1), after = this.starts.get(start + length);
    if (before) { this.remove(start - before, before); start -= before; length += before; }
    if (after) { this.remove(start + length, after); length += after; }
    this.insert(start, length);
  }

  /** Returns the first page of a free run, or 0 when no run is long enough. */
  allocate(length: number): number {
    let start = 0, size = 0;
    if (this.type === "map" && this.bySize.has(length)) {
      size = length;
      start = this.bySize.get(length)!.values().next().value!;
    } else {
      for (const [candidate, spans] of this.bySize) {
        if (candidate < length) continue;
        if (this.type === "map") { size = candidate; start = spans.values().next().value!; break; }
        for (const first of spans) if (!start || first < start) { start = first; size = candidate; }
      }
    }
    if (!start) return 0;
    this.remove(start, size);
    if (size > length) this.insert(start + length, size - length);
    return start;
  }
}
