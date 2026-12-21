export type Int64 = string | number | bigint;
export type SortOrder = "NONE" | "ASCEND" | "DESCEND" | number;
export type SortTarget = "KEY" | "VERSION" | "CREATE" | "MOD" | "VALUE" | number;
export type CompareTarget = "VERSION" | "CREATE" | "MOD" | "VALUE" | "LEASE" | number;
export type CompareResult = "EQUAL" | "GREATER" | "LESS" | "NOT_EQUAL" | number;

export interface Header {
  revision: string;
  cluster_id?: string;
  member_id?: string;
  raft_term?: string;
}

export interface KeyValue {
  key: Buffer;
  value: Buffer;
  create_revision: string;
  mod_revision: string;
  version: string;
  lease: string;
}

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

export interface RangeResponse {
  header: Header;
  kvs: KeyValue[];
  more: boolean;
  count: string;
}

export interface PutRequest {
  key: Uint8Array;
  value?: Uint8Array;
  lease?: Int64;
  prev_kv?: boolean;
  ignore_value?: boolean;
  ignore_lease?: boolean;
}

export interface PutResponse { header: Header; prev_kv?: KeyValue }
export interface DeleteRequest { key: Uint8Array; range_end?: Uint8Array; prev_kv?: boolean }
export interface DeleteResponse { header: Header; deleted: string; prev_kvs: KeyValue[] }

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

export interface RequestOp {
  request_range?: RangeRequest;
  request_put?: PutRequest;
  request_delete_range?: DeleteRequest;
  request_txn?: TxnRequest;
}

export interface ResponseOp {
  response_range?: RangeResponse;
  response_put?: PutResponse;
  response_delete_range?: DeleteResponse;
  response_txn?: TxnResponse;
}

export interface TxnRequest { compare?: Compare[]; success?: RequestOp[]; failure?: RequestOp[] }
export interface TxnResponse { header: Header; succeeded: boolean; responses: ResponseOp[] }

export interface WatchEvent {
  type: "PUT" | "DELETE";
  kv: KeyValue;
  prev_kv?: KeyValue;
}
