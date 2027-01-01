import type { Int64Text, KeyValue, WatchEvent } from "../core/messages.js";

export interface StandardSchema {
  readonly "~standard": {
    readonly version: 1;
    readonly vendor: string;
    readonly validate: (value: unknown) => StandardResult | Promise<StandardResult>;
  };
}

type StandardResult =
  | { readonly value: unknown; readonly issues?: undefined }
  | { readonly issues: readonly StandardIssue[] };

interface StandardIssue {
  readonly message: string;
  readonly path?: readonly (PropertyKey | { readonly key: PropertyKey })[] | undefined;
}

/**
 * Checks a JSON value and gives it a type: a schema from Zod, Valibot, ArkType, or any other library that follows
 * Standard Schema, or a function that returns the checked value and throws for a wrong one.
 */
export type ValueSchema = StandardSchema | ((value: unknown) => unknown);

/** Reads the stored bytes directly, before text conversion or JSON parsing. */
export interface ValueDecoder<Output = unknown> {
  readonly decode: (bytes: Buffer) => Output | Promise<Output>;
}

/** How to return values. Keys are text in each case. */
export type ValueFormat = "text" | "json" | ValueSchema | ValueDecoder;

/** Chooses what a read returns. Without `as`, keys and values are buffers. */
export interface FormatOption<Format extends ValueFormat> {
  /** Choose text, parsed JSON, a JSON schema, or a decoder for the stored bytes. */
  as: Format;
}

/** The type of a value read with this `as` option. */
export type ValueOf<Format extends ValueFormat> =
  Format extends "text" ? string : Format extends "json" ? unknown :
  Format extends { readonly "~standard": { readonly validate: (value: unknown) => infer Result } } ?
    Extract<Awaited<Result>, { readonly value: unknown }>["value"] :
  Format extends (value: unknown) => infer Output ? Awaited<Output> :
  Format extends ValueDecoder<infer Output> ? Awaited<Output> : never;

/** An entry read with this `as` option. */
export type EntryOf<Format extends ValueFormat> = KeyValue<string, ValueOf<Format>>;

/** A watch event read with this `as` option. A deleted key has no value. */
export type EventOf<Format extends ValueFormat> =
  | { type: "PUT"; kv: EntryOf<Format>; prev_kv?: EntryOf<Format> }
  | { type: "DELETE"; kv: KeyValue<string, undefined>; prev_kv?: EntryOf<Format> };

/** One problem that a schema found in a stored value. */
export interface ValueIssue {
  /** Where the problem is, such as `["servers", 0, "port"]`. */
  readonly path: readonly (string | number)[];
  /** What the schema says about it. */
  readonly message: string;
}

/**
 * Thrown when a stored value is not JSON (`INVALID_JSON`) or a decoder or schema rejects it (`INVALID_VALUE`).
 * The value itself is never part of the error, because it can be a secret.
 */
export class InvalidValueError extends Error {
  constructor(
    /** `INVALID_JSON`, or `INVALID_VALUE` when the decoder or schema rejected the value. */
    readonly code: "INVALID_JSON" | "INVALID_VALUE",
    /** The key of the value. */
    readonly key: string,
    /** The revision of the entry or of the change that has the value. To skip it, continue a watch from the next revision. */
    readonly revision: Int64Text,
    /** What the schema found, without the value. */
    readonly issues: readonly ValueIssue[] = [],
  ) {
    const details = issues.map(({ path, message }) => (path.length ? path.join(".") + ": " : "") + message).join("; ");
    super(code === "INVALID_JSON" ? `The value of ${key} is not JSON` : `The value of ${key} is invalid${details && ": " + details}`);
    this.name = "InvalidValueError";
  }
}

const maxIssues = 20;

async function decodeValue(bytes: Buffer, format: ValueFormat, key: string, revision: Int64Text): Promise<unknown> {
  // Standard Schema objects can also have a decode method. Keep their JSON validation path.
  if (typeof format === "object" && !("~standard" in format)) {
    try { return await format.decode(bytes); }
    catch { throw new InvalidValueError("INVALID_VALUE", key, revision); }
  }
  const text = bytes.toString();
  if (format === "text") return text;
  let value: unknown;
  try { value = JSON.parse(text); } catch { throw new InvalidValueError("INVALID_JSON", key, revision); }
  if (format === "json") return value;
  if (typeof format !== "function") {
    const result = await format["~standard"].validate(value);
    if (result.issues === undefined) return result.value;
    throw new InvalidValueError("INVALID_VALUE", key, revision, result.issues.slice(0, maxIssues).map(({ message, path = [] }) => ({
      message, path: path.map((part) => typeof part === "object" ? part.key : part).map((part) => typeof part === "symbol" ? String(part.description) : part),
    })));
  }
  try { return await format(value); }
  catch (error) {
    throw new InvalidValueError("INVALID_VALUE", key, revision, [{ path: [], message: error instanceof Error ? error.message : String(error) }]);
  }
}

export async function decodeEntry(kv: KeyValue, format: ValueFormat, revision = kv.mod_revision): Promise<KeyValue<string, unknown>> {
  const key = kv.key.toString();
  return { ...kv, key, value: await decodeValue(kv.value, format, key, revision) };
}

export async function decodeEvent(event: WatchEvent, format: ValueFormat): Promise<EventOf<"json">> {
  const previous = event.prev_kv ? { prev_kv: await decodeEntry(event.prev_kv, format, event.kv.mod_revision) } : {};
  return event.type === "DELETE" ? { type: event.type, kv: { ...event.kv, key: event.kv.key.toString(), value: undefined }, ...previous } :
    { type: event.type, kv: await decodeEntry(event.kv, format), ...previous };
}

export function checkFormat(format: ValueFormat | undefined): void {
  if (format === undefined || format === "text" || format === "json" || typeof format === "function" ||
    typeof format === "object" && format !== null && ("~standard" in format || typeof format.decode === "function")) return;
  throw new TypeError('The "as" option takes "text", "json", a function, a byte decoder, or a schema that follows Standard Schema');
}
