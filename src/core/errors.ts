/** The gRPC status numbers, for comparing with `EtcdError.status`. */
export const RpcCode = {
  Cancelled: 1,
  Unknown: 2,
  InvalidArgument: 3,
  DeadlineExceeded: 4,
  NotFound: 5,
  AlreadyExists: 6,
  PermissionDenied: 7,
  ResourceExhausted: 8,
  FailedPrecondition: 9,
  Aborted: 10,
  OutOfRange: 11,
  Unimplemented: 12,
  Internal: 13,
  Unavailable: 14,
  DataLoss: 15,
  Unauthenticated: 16,
} as const;

const codes = ["OK", "CANCELLED", "UNKNOWN", "INVALID_ARGUMENT", "DEADLINE_EXCEEDED", "NOT_FOUND", "ALREADY_EXISTS", "PERMISSION_DENIED",
  "RESOURCE_EXHAUSTED", "FAILED_PRECONDITION", "ABORTED", "OUT_OF_RANGE", "UNIMPLEMENTED", "INTERNAL", "UNAVAILABLE", "DATA_LOSS",
  "UNAUTHENTICATED"] as const;

/** The name of a gRPC status, such as `NOT_FOUND`. */
export type EtcdErrorCode = Exclude<(typeof codes)[number], "OK">;

/** A call that etcd rejected, that did not reach etcd, or that was cancelled. */
export class EtcdError extends Error {
  /** What went wrong, such as `NOT_FOUND`, `UNAVAILABLE`, or `DEADLINE_EXCEEDED`. */
  readonly code: EtcdErrorCode;

  constructor(
    /** The number of the gRPC status. `RpcCode` has names for them. */
    readonly status: number,
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = "EtcdError";
    const code = codes[status];
    this.code = code === undefined || code === "OK" ? "UNKNOWN" : code;
  }
}

/** Why a member failed, for `EtcdServerError.code`. The server guide lists the meanings. */
export type EtcdServerErrorCode = "INVALID_OPTIONS" | "INVALID_DATA_DIR" | "INVALID_SNAPSHOT" | "DATA_DIR_IN_USE" | "DISCOVERY_FAILED" |
  "FILE_LOCK_UNAVAILABLE" | "SERVER_CLOSED";

/** A member that cannot start or answer because of its options, its data directory, or its state. */
export class EtcdServerError extends Error {
  constructor(
    /** What went wrong, such as `INVALID_OPTIONS` or `DATA_DIR_IN_USE`. */
    readonly code: EtcdServerErrorCode,
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = "EtcdServerError";
  }
}

/**
 * Turns an error of gRPC into an `EtcdError`. Call it in an async function: the stack then leads to the code that made the call,
 * while the stack of the gRPC error ends in the network code.
 */
export function etcdError(error: unknown, signal?: AbortSignal): unknown {
  if (signal?.aborted) return new EtcdError(RpcCode.Cancelled, "Request cancelled", { cause: signal.reason });
  if (error instanceof EtcdError || !(error instanceof Error) || !("code" in error) || typeof error.code !== "number") return error;
  return new EtcdError(error.code, "details" in error && typeof error.details === "string" && error.details || error.message);
}

export const errors = {
  emptyKey: () => new EtcdError(RpcCode.InvalidArgument, "etcdserver: key is not provided"),
  compacted: () => new EtcdError(RpcCode.OutOfRange, "etcdserver: mvcc: required revision has been compacted"),
  futureRevision: () => new EtcdError(RpcCode.OutOfRange, "etcdserver: mvcc: required revision is a future revision"),
  keyNotFound: () => new EtcdError(RpcCode.InvalidArgument, "etcdserver: key not found"),
  duplicateKey: () => new EtcdError(RpcCode.InvalidArgument, "etcdserver: duplicate key given in txn request"),
  leaseNotFound: () => new EtcdError(RpcCode.NotFound, "etcdserver: requested lease not found"),
  invalid: (message: string) => new EtcdError(RpcCode.InvalidArgument, `etcdserver: ${message}`),
};
