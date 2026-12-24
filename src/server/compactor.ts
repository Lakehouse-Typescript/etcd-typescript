import { EtcdServerError } from "../core/errors.js";
export type CompactionMode = "periodic" | "revision";
export interface CompactionSettings { mode: CompactionMode; retention: bigint }

const units: Record<string, bigint> = {
  ns: 1n, us: 1_000n, "µs": 1_000n, "μs": 1_000n, ms: 1_000_000n,
  s: 1_000_000_000n, m: 60_000_000_000n, h: 3_600_000_000_000n,
};

export function compactionSettings(mode: string, value: string): CompactionSettings | undefined {
  if (mode !== "periodic" && mode !== "revision") throw new EtcdServerError("INVALID_OPTIONS", "Invalid auto-compaction mode");
  let retention = 0n;
  if (/^\+?\d+$/.test(value)) {
    retention = BigInt(value) * (mode === "periodic" ? units.h! : 1n);
  } else {
    const part = /(\d+(?:\.\d*)?|\.\d+)(ns|us|µs|μs|ms|s|m|h)/gy;
    let offset = value.startsWith("+") ? 1 : 0;
    while (offset < value.length) {
      part.lastIndex = offset;
      const match = part.exec(value);
      if (!match) throw new EtcdServerError("INVALID_OPTIONS", "Invalid auto-compaction retention");
      const [whole = "", fraction = ""] = match[1]!.split(".");
      const unit = units[match[2]!]!;
      retention += BigInt(whole || "0") * unit + BigInt(fraction || "0") * unit / 10n ** BigInt(fraction.length);
      offset = part.lastIndex;
    }
    if (!offset || value === "+") throw new EtcdServerError("INVALID_OPTIONS", "Invalid auto-compaction retention");
  }
  if (retention >= 1n << 63n) throw new EtcdServerError("INVALID_OPTIONS", "Invalid auto-compaction retention");
  return retention === 0n ? undefined : { mode, retention };
}

interface Clock {
  now(): number;
  schedule(callback: () => void, delay: number): { cancel(): void };
}

const clock: Clock = {
  now: Date.now,
  schedule(callback, delay) {
    const timer = setTimeout(callback, Math.max(1, delay));
    timer.unref();
    return { cancel: () => clearTimeout(timer) };
  },
};

export class AutoCompactor {
  private timer: { cancel(): void } | undefined;
  private stopped = true;
  private revisions: bigint[] = [];
  private lastRevision = 0n;
  private lastSuccess = 0;
  private compactInterval = 0;
  private readonly periodMs: number;
  private readonly interval: number;
  private readonly samples: number;

  constructor(private readonly settings: CompactionSettings, private readonly revision: () => bigint,
    private readonly compact: (revision: bigint) => Promise<void>, private readonly time: Clock = clock) {
    this.periodMs = settings.mode === "periodic" ? Number(settings.retention) / 1_000_000 : 0;
    this.interval = settings.mode === "revision" ? 300_000 : Math.max(1, Math.min(this.periodMs, 3_600_000) / 10);
    this.samples = settings.mode === "revision" ? 0 : Math.floor(this.periodMs / this.interval) + 1;
  }

  start(): void {
    if (!this.stopped) return;
    this.stopped = false;
    this.lastSuccess = this.time.now();
    this.compactInterval = this.periodMs;
    this.schedule();
  }

  private schedule(): void {
    if (this.stopped) return;
    if (this.settings.mode === "periodic") {
      this.revisions.push(this.revision());
      if (this.revisions.length > this.samples) this.revisions.shift();
    }
    this.timer = this.time.schedule(() => { void this.tick(); }, this.interval);
  }

  private async tick(): Promise<void> {
    if (this.stopped) return;
    const revision = this.settings.mode === "revision" ? this.revision() - this.settings.retention : this.revisions[0] ?? 0n;
    const due = this.settings.mode === "revision" || this.time.now() - this.lastSuccess >= this.compactInterval;
    if (due && revision > 0n && revision !== this.lastRevision) {
      this.compactInterval = Math.min(this.periodMs, 3_600_000);
      try {
        await this.compact(revision);
        this.lastRevision = revision;
        this.lastSuccess = this.time.now();
      } catch { /* Retry on the next interval. */ }
    }
    this.schedule();
  }

  stop(): void {
    this.stopped = true;
    this.timer?.cancel();
    this.timer = undefined;
    this.revisions = [];
    this.lastRevision = 0n;
  }
}
