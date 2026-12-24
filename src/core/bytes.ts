import type { Int64Text } from "./messages.js";

/** Returns the end of the range that holds every key with this prefix. Calls with a `prefix` option do this for you. */
export function prefixEnd(key: Uint8Array): Buffer {
  const end = Buffer.from(key);
  for (let i = end.length - 1; i >= 0; i--) {
    if (end[i] !== 255) {
      end[i] = end[i]! + 1;
      return end.subarray(0, i + 1);
    }
  }
  return Buffer.from([0]);
}

export function inRange(key: Uint8Array, start: Uint8Array, end?: Uint8Array): boolean {
  if (!end?.length) return Buffer.compare(key, start) === 0;
  return Buffer.compare(key, start) >= 0 &&
    (end.length === 1 && end[0] === 0 || Buffer.compare(key, end) < 0);
}

export function int64Text(value: bigint | number): Int64Text { return `${BigInt(value)}`; }

export function int64(value: string | number | bigint | undefined): bigint {
  if (value === undefined || value === "") return 0n;
  if (typeof value === "number" && !Number.isSafeInteger(value)) throw new RangeError("Unsafe integer");
  const n = BigInt(value);
  if (n < -(1n << 63n) || n >= 1n << 63n) throw new RangeError("Integer outside int64 range");
  return n;
}
