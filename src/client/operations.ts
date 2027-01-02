import { EtcdError, RpcCode } from "../core/errors.js";
import type {
  Compare,
  CompareResult,
  CompareTarget,
  DeleteOp,
  DeleteRequest,
  Int64,
  Int64Text,
  PutOp,
  PutRequest,
  RangeOp,
  RangeRequest,
  TxnOp,
  TxnRequest,
} from "../core/messages.js";
import {
  splitOptions,
  splitReadOptions,
  type DeleteOptions,
  type OperationOptions,
  type PutOptions,
  type RangeOptions,
} from "./options.js";
import { type Key, bytes } from "./key.js";
export { type Key, bytes } from "./key.js";

/** A watch asked for changes that were compacted. Read the keys again and watch from the revision of that response. */
export class CompactedError extends EtcdError {
  constructor(
    /** The compacted revision. Later revisions can still be read and watched. */
    readonly revision: Int64Text,
  ) {
    super(RpcCode.OutOfRange, "etcdserver: mvcc: required revision has been compacted");
    this.name = "CompactedError";
  }
}

/** Operations for `Transaction.then` and `Transaction.else`. */
export const op: {
  /** Reads one key, or many with `prefix` or `rangeEnd`. */
  range(key: Key, options?: OperationOptions<RangeOptions>): RangeOp;
  /** @deprecated Use camelCase options: `op.range(key, { sortOrder: "DESCEND" })`. */
  range(key: Key, options: Omit<RangeRequest, "key">): RangeOp;
  /** Stores a value. */
  put(key: Key, value: Key, options?: OperationOptions<PutOptions>): PutOp;
  /** @deprecated Use camelCase options: `op.put(key, value, { previous: true })`. */
  put(key: Key, value: Key, options: Omit<PutRequest, "key" | "value">): PutOp;
  /** Deletes one key, or many with `prefix` or `rangeEnd`. */
  delete(key: Key, options?: OperationOptions<DeleteOptions>): DeleteOp;
  /** @deprecated Use camelCase options: `op.delete(key, { rangeEnd, previous: true })`. */
  delete(key: Key, options: Omit<DeleteRequest, "key">): DeleteOp;
  /** Runs a nested transaction. */
  txn(request: TxnRequest): TxnOp;
} = {
  range: (key: Key, options?: object): RangeOp => ({ request_range: splitReadOptions(key, options).request }),
  put: (key: Key, value: Key, options?: object): PutOp => ({ request_put: { ...splitOptions(key, options).request, value: bytes(value) } }),
  delete: (key: Key, options?: object): DeleteOp => ({ request_delete_range: splitOptions(key, options).request }),
  txn: (request) => ({ request_txn: request }),
};

/** The kind of value a comparison target takes: bytes for `VALUE`, a 64-bit integer for all others. */
export type CompareValue<Target extends CompareTarget> = Target extends "VALUE" | 3 ? Key : Int64;

/**
 * A condition for `Transaction.if`.
 * @param key The key to look at.
 * @param target What to compare: its `VALUE`, the revision of its last change (`MOD`) or creation (`CREATE`), its `VERSION`, or its `LEASE`. A missing key counts as 0.
 * @param result How the key compares to `value`.
 * @param value Text or bytes for `VALUE`, a 64-bit integer for the other targets.
 * @param options Applies the comparison to every key with the `prefix`, or from `key` up to `rangeEnd`.
 */
export function compare<Target extends CompareTarget>(key: Key, target: Target, result: CompareResult,
  value: NoInfer<CompareValue<Target>>, options?: { prefix?: boolean | undefined; rangeEnd?: Key | undefined }): Compare;

/** @deprecated Use an options object: `compare(key, target, result, value, { rangeEnd })`. */
export function compare<Target extends CompareTarget>(key: Key, target: Target, result: CompareResult,
  value: NoInfer<CompareValue<Target>>, rangeEnd: Key): Compare;

export function compare(key: Key, target: CompareTarget, result: CompareResult, value: Key | Int64,
  options?: Key | { prefix?: boolean | undefined; rangeEnd?: Key | undefined }): Compare {
  const field = target === "VALUE" || target === 3 ? "value" : target === "CREATE" || target === 1 ? "create_revision" :
    target === "MOD" || target === 2 ? "mod_revision" : target === "LEASE" || target === 4 ? "lease" : "version";
  const encoded = field === "value" ? bytes(value as Key) : value as Int64;
  const range = typeof options === "string" || options instanceof Uint8Array ? { rangeEnd: options } : options;
  return { ...splitReadOptions(key, range).request, ...(target === undefined ? {} : { target }), ...(result === undefined ? {} : { result }),
    [field]: encoded };
}
