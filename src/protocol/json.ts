export class JsonNumber {
  constructor(readonly source: string) {}
}

export function parseJson(source: string): unknown {
  return JSON.parse(source, (_key: string, value: unknown, context?: { source?: string }) =>
    typeof value === "number" ? new JsonNumber(context?.source ?? String(value)) : value);
}

export function jsonInteger(value: unknown, bits: number, signed: boolean): bigint {
  const source = value instanceof JsonNumber ? value.source : typeof value === "string" ? value : undefined;
  const match = source && /^(-?)(0|[1-9]\d*)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/.exec(source);
  if (!match) throw new Error("Invalid integer");
  let digits = (match[2]! + (match[3] ?? "")).replace(/^0+/, "");
  if (!digits) return 0n;
  const scale = Number(match[4] ?? 0) - (match[3]?.length ?? 0);
  if (!Number.isSafeInteger(scale)) throw new Error("Invalid integer");
  if (scale < 0) {
    if (-scale >= digits.length || /[^0]/.test(digits.slice(scale))) throw new Error("Invalid integer");
    digits = digits.slice(0, scale);
  } else {
    if (digits.length + scale > 20) throw new Error("Integer outside range");
    digits += "0".repeat(scale);
  }
  if (digits.length > 20) throw new Error("Integer outside range");
  const integer = BigInt(match[1] + digits), width = BigInt(bits - (signed ? 1 : 0));
  if (integer < (signed ? -(1n << width) : 0n) || integer >= 1n << width) throw new Error("Integer outside range");
  return integer;
}
