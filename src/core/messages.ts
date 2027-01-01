/** A 64-bit integer as etcd returns it: decimal digits, because a number cannot hold every value. */
export type Int64Text = `${bigint}`;
/** A 64-bit integer in a request: the text etcd returned, a bigint, or a safe integer. Calculate with `BigInt(revision) + 1n`. */
export type Int64 = Int64Text | number | bigint;
/** Direction of a sorted read. */
export type SortOrder = "NONE" | "ASCEND" | "DESCEND" | number;
/** What a read sorts by: the key, its value, its version, or the revision of its creation or last change. */
export type SortTarget = "KEY" | "VERSION" | "CREATE" | "MOD" | "VALUE" | number;
/** What a transaction compares. See `compare`. */
export type CompareTarget = "VERSION" | "CREATE" | "MOD" | "VALUE" | "LEASE" | number;
/** How a transaction compares. */
export type CompareResult = "EQUAL" | "GREATER" | "LESS" | "NOT_EQUAL" | number;

/** Part of every response: the state of the store when etcd answered. */
export interface Header {
  /** The latest revision of the store. Read or watch from here to continue without a gap. */
  revision: Int64Text;
  cluster_id?: Int64Text;
  member_id?: Int64Text;
  raft_term?: Int64Text;
}

/** A stored entry with its revisions. Keys and values are buffers, or text and checked values when a read used `as`. */
export interface KeyValue<Key = Buffer, Value = Buffer> {
  key: Key;
  value: Value;
  /** The revision that created the key. */
  create_revision: Int64Text;
  /** The revision of the last change. */
  mod_revision: Int64Text;
  /** 1 for a new key, and one more with every change. */
  version: Int64Text;
  /** The lease that the key belongs to, or `"0"`. */
  lease: Int64Text;
}

/** The protobuf request of `KV.Range`. */
export interface RangeRequest {
  key: Uint8Array;
  range_end?: Uint8Array;
  limit?: Int64;
  revision?: Int64;
  sort_order?: SortOrder;
  sort_target?: SortTarget;
  serializable?: boolean;
  keys_only?: boolean;
  count_only?: boolean;
  min_mod_revision?: Int64;
  max_mod_revision?: Int64;
  min_create_revision?: Int64;
  max_create_revision?: Int64;
}

/** The entries that a read found. */
export interface RangeResponse<Entry = KeyValue> {
  header: Header;
  /** The entries, sorted by key unless the call asked for another order. */
  kvs: Entry[];
  /** Whether `limit` cut off further entries. */
  more: boolean;
  /** The number of matching keys, also beyond `limit`. */
  count: Int64Text;
}

/** The protobuf request of `KV.Put`. */
export interface PutRequest {
  key: Uint8Array;
  value?: Uint8Array;
  lease?: Int64;
  prev_kv?: boolean;
  ignore_value?: boolean;
  ignore_lease?: boolean;
}

/** The result of a write. `prev_kv` is the replaced entry when the call asked for `previous`. */
export interface PutResponse { header: Header; prev_kv?: KeyValue }
/** The protobuf request of `KV.DeleteRange`. */
export interface DeleteRequest { key: Uint8Array; range_end?: Uint8Array; prev_kv?: boolean }
/** The result of a deletion. `prev_kvs` has the deleted entries when the call asked for `previous`. */
export interface DeleteResponse {
  header: Header;
  /** The number of deleted keys. */
  deleted: Int64Text;
  prev_kvs: KeyValue[];
}

/** A condition of a transaction. Create it with `compare`. */
export interface Compare {
  key: Uint8Array;
  range_end?: Uint8Array;
  result?: CompareResult;
  target?: CompareTarget;
  version?: Int64;
  create_revision?: Int64;
  mod_revision?: Int64;
  value?: Uint8Array;
  lease?: Int64;
}

type OneOf<Fields> = { [Name in keyof Fields]:
  { [Field in Name]: Fields[Field] } & { [Field in Exclude<keyof Fields, Name>]?: undefined } };
type RequestOps = OneOf<{ request_range: RangeRequest; request_put: PutRequest; request_delete_range: DeleteRequest; request_txn: TxnRequest }>;
type ResponseOps = OneOf<{ response_range: RangeResponse; response_put: PutResponse; response_delete_range: DeleteResponse; response_txn: TxnResponse }>;

export type RangeOp = RequestOps["request_range"];
export type PutOp = RequestOps["request_put"];
export type DeleteOp = RequestOps["request_delete_range"];
export type TxnOp = RequestOps["request_txn"];
/** One operation of a transaction. Create it with `op.range`, `op.put`, `op.delete`, or `op.txn`. */
export type RequestOp = RangeOp | PutOp | DeleteOp | TxnOp;

export type RangeResult = ResponseOps["response_range"];
export type PutResult = ResponseOps["response_put"];
export type DeleteResult = ResponseOps["response_delete_range"];
export type TxnResult = ResponseOps["response_txn"];
/** The response to one operation of a transaction. Exactly one of the four fields is set. */
export type ResponseOp = RangeResult | PutResult | DeleteResult | TxnResult;

/** The response type that belongs to an operation type. */
export type ResponseFor<Operation extends RequestOp> =
  Operation extends RangeOp ? RangeResult : Operation extends PutOp ? PutResult :
  Operation extends DeleteOp ? DeleteResult : Operation extends TxnOp ? TxnResult : never;

/** The protobuf request of `KV.Txn`. `client.transaction()` builds it step by step. */
export interface TxnRequest { compare?: Compare[]; success?: RequestOp[]; failure?: RequestOp[] }
/** The result of `client.txn()`. */
export interface TxnResponse { header: Header; succeeded: boolean; responses: ResponseOp[] }

// Operations can also be added later through another reference to the same transaction, so the list stays open at the end.
export type ResponsesFor<Operations extends readonly RequestOp[]> =
  [...{ [Index in keyof Operations]: ResponseFor<Operations[Index]> }, ...ResponseOp[]];

/** The result of a transaction. `succeeded` tells which branch ran, and `responses` follow the operations of that branch. */
export type TransactionResult<Then extends readonly RequestOp[] = RequestOp[], Else extends readonly RequestOp[] = RequestOp[]> =
  | { header: Header; succeeded: true; responses: ResponsesFor<Then> }
  | { header: Header; succeeded: false; responses: ResponsesFor<Else> };

/** One change of a key. For `DELETE`, `kv` has the key and the revision, and an empty value. */
export interface WatchEvent {
  /** `PUT` for a new or changed key, `DELETE` for a deleted or expired one. */
  type: "PUT" | "DELETE";
  /** The entry after the change. */
  kv: KeyValue;
  /** The entry before the change, when the watch asked for `previous`. */
  prev_kv?: KeyValue;
}
