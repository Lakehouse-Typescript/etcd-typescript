import { createReadStream, createWriteStream, existsSync, mkdirSync, readdirSync, renameSync, statSync, unlinkSync } from "node:fs";
import { basename, dirname, extname, join } from "node:path";
import { pipeline } from "node:stream/promises";
import { createGzip } from "node:zlib";

interface RotationConfig { maxsize: number; maxage: number; maxbackups: number; localtime: boolean; compress: boolean }

function configuration(value?: string): RotationConfig {
  const defaults: RotationConfig = { maxsize: 100, maxage: 0, maxbackups: 0, localtime: false, compress: false };
  let input: unknown;
  try { input = value === undefined ? {} : JSON.parse(value); }
  catch { throw new Error("Invalid log rotation configuration"); }
  if (!input || typeof input !== "object" || Array.isArray(input)) throw new Error("Invalid log rotation configuration");
  for (const [key, setting] of Object.entries(input)) {
    const name = key.toLowerCase();
    if (name === "maxsize" || name === "maxage" || name === "maxbackups") {
      if (!Number.isSafeInteger(setting) || setting < 0) throw new Error("Invalid log rotation configuration");
      defaults[name] = setting;
    } else if (name === "localtime" || name === "compress") {
      if (typeof setting !== "boolean") throw new Error("Invalid log rotation configuration");
      defaults[name] = setting;
    }
  }
  if (!defaults.maxsize) defaults.maxsize = 100;
  if (!Number.isSafeInteger(defaults.maxsize * 1024 * 1024)) throw new Error("Invalid log rotation configuration");
  return defaults;
}

export class LogRotation {
  private readonly config: RotationConfig;
  private readonly directory: string;
  private readonly stem: string;
  private readonly extension: string;
  private maintenance = Promise.resolve();

  constructor(private readonly path: string, settings?: string) {
    this.config = configuration(settings);
    this.directory = dirname(path);
    this.extension = extname(path);
    this.stem = basename(path, this.extension);
    mkdirSync(this.directory, { recursive: true, mode: 0o750 });
  }

  private backupName(): string {
    for (let time = Date.now();; time++) {
      const date = new Date(time);
      const adjusted = this.config.localtime ? new Date(time - date.getTimezoneOffset() * 60_000) : date;
      const stamp = adjusted.toISOString().slice(0, -1).replace(/:/g, "-");
      const name = join(this.directory, this.stem + "-" + stamp + this.extension);
      if (!existsSync(name) && !existsSync(name + ".gz")) return name;
    }
  }

  private async maintain(backup: string): Promise<void> {
    if (this.config.compress) {
      await pipeline(createReadStream(backup), createGzip(), createWriteStream(backup + ".gz", { flags: "wx", mode: 0o640 }));
      unlinkSync(backup);
    }
    const prefix = this.stem + "-", suffix = this.extension;
    const files = readdirSync(this.directory).flatMap((name) => {
      const raw = name.endsWith(".gz") ? name.slice(0, -3) : name;
      if (!raw.startsWith(prefix) || !raw.endsWith(suffix)) return [];
      const stamp = raw.slice(prefix.length, suffix ? -suffix.length : undefined);
      if (!/^\d{4}-\d\d-\d\dT\d\d-\d\d-\d\d\.\d{3}$/.test(stamp)) return [];
      const date = Date.parse(stamp.replace(/T(\d\d)-(\d\d)-(\d\d)/, "T$1:$2:$3") + (this.config.localtime ? "" : "Z"));
      return Number.isFinite(date) ? [{ name, date }] : [];
    }).sort((a, b) => b.date - a.date);
    const cutoff = Date.now() - this.config.maxage * 86_400_000;
    for (const [index, file] of files.entries()) {
      if (this.config.maxbackups && index >= this.config.maxbackups || this.config.maxage && file.date < cutoff) {
        unlinkSync(join(this.directory, file.name));
      }
    }
  }

  beforeWrite(bytes: number): void {
    const maximum = this.config.maxsize * 1024 * 1024;
    if (bytes > maximum) throw new Error("Log entry exceeds the rotation size");
    const size = existsSync(this.path) ? statSync(this.path).size : 0;
    if (size && size + bytes > maximum) {
      const backup = this.backupName();
      renameSync(this.path, backup);
      this.maintenance = this.maintenance.then(() => this.maintain(backup)).catch((error: unknown) => {
        process.stderr.write((error instanceof Error ? error.message : String(error)) + "\n");
      });
    }
  }
}
