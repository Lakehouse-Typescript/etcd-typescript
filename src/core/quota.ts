import type { PutRequest, TxnRequest } from "./messages.js";

export const DEFAULT_BACKEND_QUOTA_BYTES = 2 * 1024 ** 3;

export function putCost(request: PutRequest): number {
  return 256 + request.key.length + (request.value?.length ?? 0);
}

export function txnCost(request: TxnRequest): number {
  const branchCost = (operations: TxnRequest["success"]) =>
    (operations ?? []).reduce((sum, operation) => sum + (operation.request_put ? putCost(operation.request_put) : 0), 0);
  return Math.max(branchCost(request.success), branchCost(request.failure));
}

export const LEASE_GRANT_COST = 64;
