import { EtcdError } from "./core/errors.js";

export {
  EtcdError, EtcdServerError, RpcCode,
  type EtcdErrorCode,
  type EtcdServerErrorCode,
} from "./core/errors.js";
export { CompactedError } from "./client/client.js";
export { InvalidValueError } from "./client/values.js";

/** Match EtcdError and optionally narrow its code. */
export function isEtcdError<Code extends EtcdError["code"]>(
  error: unknown, code: Code, ...others: Code[]
): error is EtcdError & { readonly code: Code };
export function isEtcdError(
  error: unknown, ...codes: EtcdError["code"][]
): error is EtcdError;
export function isEtcdError(
  error: unknown, ...codes: EtcdError["code"][]
): error is EtcdError {
  return error instanceof EtcdError &&
    (codes.length === 0 || codes.includes(error.code));
}
