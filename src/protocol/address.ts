import { EtcdServerError } from "../core/errors.js";

export interface UnixAddress { path: string; secure: boolean }

export function unixAddress(value: string): UnixAddress | undefined {
  const match = /^(unixs?):(.*)$/s.exec(value);
  if (!match) return undefined;
  const raw = match[2]!.startsWith("//") ? match[2]!.slice(2) : match[2]!;
  if (!raw || /[\0?#]/.test(raw)) throw new EtcdServerError("INVALID_OPTIONS", "Invalid Unix socket URL: " + value);
  let path: string;
  try { path = decodeURIComponent(raw); } catch { throw new EtcdServerError("INVALID_OPTIONS", "Invalid Unix socket URL: " + value); }
  if (!path || path.includes("\0")) throw new EtcdServerError("INVALID_OPTIONS", "Invalid Unix socket URL: " + value);
  return { path, secure: match[1] === "unixs" };
}
