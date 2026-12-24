import { EtcdServerError } from "../core/errors.js";

/** Where traces go, and how many. */
export interface DistributedTracingOptions {
  /** Default: `false`. */
  enabled?: boolean | undefined;
  /** The gRPC address of the collector. Default: `localhost:4317`. */
  address?: string | undefined;
  /** The name of the service in the traces. Default: `etcd`. */
  serviceName?: string | undefined;
  /** Tells the members apart in the traces. */
  instanceId?: string | undefined;
  /** How many of a million requests are traced, unless the caller has decided already. Default: 0. */
  samplingRatePerMillion?: number | undefined;
}

export interface TraceScope {
  run<T>(action: () => T): T;
  end(error?: unknown): void;
}

export interface TraceEngine {
  server(path: string, metadata: Record<string, string>): TraceScope;
  operation<T>(name: string, attributes: Record<string, string | number | boolean>, action: () => Promise<T>): Promise<T>;
  close(): Promise<void>;
}

export class ServerTracing {
  private engine: TraceEngine | undefined;
  readonly enabled: boolean;

  constructor(private readonly options: DistributedTracingOptions = {}) {
    this.enabled = options.enabled ?? false;
    const rate = options.samplingRatePerMillion ?? 0;
    if (this.enabled && (!Number.isSafeInteger(rate) || rate < 0 || rate > 1_000_000)) throw new EtcdServerError("INVALID_OPTIONS", "Invalid tracing sampling rate");
  }

  async start(): Promise<void> {
    if (!this.enabled || this.engine) return;
    const { createTraceEngine } = await import("./tracing-otel.js");
    this.engine = createTraceEngine(this.options);
  }

  server(path: string, metadata: Record<string, string>): TraceScope | undefined {
    return this.engine?.server(path, metadata);
  }

  operation<T>(service: string, method: string, request: Record<string, any>, action: () => Promise<T>): Promise<T> {
    if (!this.engine) return action();
    const key = (value: unknown) => value instanceof Uint8Array ? Buffer.from(value).toString() : "";
    const number = (value: unknown) => Number(value ?? 0);
    let name: string, attributes: Record<string, string | number | boolean>;
    if (service === "KV") {
      switch (method) {
        case "Range": name = "range"; attributes = { range_begin: key(request.key), range_end: key(request.range_end),
          rev: number(request.revision), limit: number(request.limit), count_only: Boolean(request.count_only), keys_only: Boolean(request.keys_only) }; break;
        case "Put": name = "put"; attributes = { key: key(request.key) }; break;
        case "DeleteRange": name = "delete_range"; attributes = { range_begin: key(request.key), range_end: key(request.range_end) }; break;
        case "Txn": name = "txn"; attributes = { compare_len: request.compare?.length ?? 0, success_len: request.success?.length ?? 0,
          failure_len: request.failure?.length ?? 0 }; break;
        case "Compact": name = "compact"; attributes = { is_physical: Boolean(request.physical), rev: number(request.revision) }; break;
        default: return action();
      }
    } else if (service === "Lease" && (method === "LeaseGrant" || method === "LeaseRevoke")) {
      name = method === "LeaseGrant" ? "lease_grant" : "lease_revoke";
      attributes = { id: number(request.ID), ttl: number(request.TTL) };
    } else return action();
    return this.engine.operation(name, attributes, action);
  }

  async close(): Promise<void> {
    const engine = this.engine;
    this.engine = undefined;
    await engine?.close();
  }
}
