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
  Unauthenticated: 16,
} as const;

export class EtcdError extends Error {
  constructor(readonly code: number, message: string) {
    super(message);
    this.name = "EtcdError";
  }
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
