import { prefixEnd } from "../core/bytes.js";
import type { Int64, SortOrder, SortTarget } from "../core/messages.js";
import { bytes, type Key } from "./client.js";
import { Lease } from "./lease.js";
import type { CallOptions } from "./transport.js";

/** Options for reading one key. */
export interface GetOptions extends CallOptions {
  /** Read the key as it was at this revision. By default etcd reads the latest one. */
  revision?: Int64 | undefined;
  /** Let the connected member answer on its own. This is faster, but the result can be out of date. */
  serializable?: boolean | undefined;
}

/** Options for reading keys. */
export interface RangeOptions extends GetOptions {
  /** Read every key that starts with the key. An empty key reads all keys. */
  prefix?: boolean | undefined;
  /** Read every key from the key up to this one, which is not included. */
  rangeEnd?: Key | undefined;
  /** Return at most this many keys. `more` in the response tells whether there are others. */
  limit?: Int64 | undefined;
  /** What to sort by. Default: `"KEY"`. */
  sortTarget?: SortTarget | undefined;
  /** The direction to sort in. */
  sortOrder?: SortOrder | undefined;
  /** Leave out the values. */
  keysOnly?: boolean | undefined;
  /** Return only `count`, without keys and values. */
  countOnly?: boolean | undefined;
  /** Leave out keys last changed before this revision. */
  minModRevision?: Int64 | undefined;
  /** Leave out keys last changed after this revision. */
  maxModRevision?: Int64 | undefined;
  /** Leave out keys created before this revision. */
  minCreateRevision?: Int64 | undefined;
  /** Leave out keys created after this revision. */
  maxCreateRevision?: Int64 | undefined;
}

/** Options for writing a key. */
export interface PutOptions extends CallOptions {
  /** Delete the key when this lease ends. */
  lease?: Lease | Int64 | undefined;
  /** Return the entry that the write replaced as `prev_kv`. */
  previous?: boolean | undefined;
  /** Keep the value and change only the lease. */
  ignoreValue?: boolean | undefined;
  /** Keep the lease and change only the value. */
  ignoreLease?: boolean | undefined;
}

/** Options for deleting keys. */
export interface DeleteOptions extends CallOptions {
  /** Delete every key that starts with the key. */
  prefix?: boolean | undefined;
  /** Delete every key from the key up to this one, which is not included. */
  rangeEnd?: Key | undefined;
  /** Return the deleted entries as `prev_kvs`. */
  previous?: boolean | undefined;
}

/** The options of a request without those of the call, for operations in a transaction. */
export type OperationOptions<Options extends CallOptions> = Omit<Options, keyof CallOptions>;

const protobufNames: Readonly<Record<string, string>> = {
  rangeEnd: "range_end", sortOrder: "sort_order", sortTarget: "sort_target", keysOnly: "keys_only", countOnly: "count_only",
  minModRevision: "min_mod_revision", maxModRevision: "max_mod_revision",
  minCreateRevision: "min_create_revision", maxCreateRevision: "max_create_revision",
  previous: "prev_kv", ignoreValue: "ignore_value", ignoreLease: "ignore_lease",
};

/** Turns one options object into the protobuf fields of a request and the options of the call. Protobuf names pass through. */
export function splitOptions(key: Key, options: object = {}, call: CallOptions = {}): { request: { key: Buffer }; call: CallOptions } {
  const request: Record<string, unknown> & { key: Buffer } = { key: bytes(key) };
  const callOptions: Record<string, unknown> = {};
  for (const [name, value] of Object.entries(options)) {
    if (value === undefined || name === "as") continue;
    if (name === "signal" || name === "timeoutMs") callOptions[name] = value;
    else if (name === "prefix") { if (value) request.range_end = prefixEnd(request.key); }
    else if (name === "rangeEnd") request.range_end = bytes(value);
    else request[protobufNames[name] ?? name] = value instanceof Lease ? value.id : value;
  }
  return { request, call: { ...callOptions, ...call } };
}

/** Like `splitOptions`, for requests in which an empty prefix stands for all keys. */
export function splitReadOptions(key: Key, options?: object, call?: CallOptions): { request: { key: Buffer }; call: CallOptions } {
  const all = options !== undefined && "prefix" in options && options.prefix && !bytes(key).length;
  return splitOptions(all ? Buffer.from([0]) : key, all ? { ...options, prefix: false, rangeEnd: Buffer.from([0]) } : options, call);
}

/** Reads the options of a call that used to take `name` as an argument of its own. */
export function namedOption<Options extends CallOptions>(name: Exclude<keyof Options, keyof CallOptions>, value: unknown, call?: CallOptions): Options {
  return (typeof value === "object" && value !== null && !(value instanceof Uint8Array) ? value :
    { ...(value === undefined ? {} : { [name]: value }), ...call }) as Options;
}
