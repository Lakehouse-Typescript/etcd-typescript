import { AsyncLocalStorage } from "node:async_hooks";
import { defaultTextMapGetter, ROOT_CONTEXT, SpanKind, SpanStatusCode, trace, type Context, type Span } from "@opentelemetry/api";
import { CompositePropagator, W3CBaggagePropagator, W3CTraceContextPropagator } from "@opentelemetry/core";
import { OTLPTraceExporter } from "@opentelemetry/exporter-trace-otlp-grpc";
import { defaultResource, resourceFromAttributes } from "@opentelemetry/resources";
import { BasicTracerProvider, BatchSpanProcessor, ParentBasedSampler, TraceIdRatioBasedSampler } from "@opentelemetry/sdk-trace-base";
import { EtcdError, EtcdServerError } from "../core/errors.js";
import type { DistributedTracingOptions, TraceEngine, TraceScope } from "./tracing.js";

export function createTraceEngine(options: DistributedTracingOptions): TraceEngine {
  const address = options.address ?? "localhost:4317";
  const full = address.includes("://") ? address : "http://" + address, endpoint = URL.canParse(full) ? new URL(full) : undefined;
  if (!endpoint?.hostname || endpoint.username || endpoint.password || endpoint.pathname !== "/" || endpoint.search || endpoint.hash) {
    throw new EtcdServerError("INVALID_OPTIONS", "Invalid tracing address: " + address);
  }
  endpoint.protocol = "http:";
  const resource = defaultResource().merge(resourceFromAttributes({ "service.name": options.serviceName ?? "etcd",
    ...(options.instanceId ? { "service.instance.id": options.instanceId } : {}) }));
  const exporter = new OTLPTraceExporter({ url: endpoint.origin });
  const provider = new BasicTracerProvider({ resource,
    sampler: new ParentBasedSampler({ root: new TraceIdRatioBasedSampler((options.samplingRatePerMillion ?? 0) / 1_000_000) }),
    spanProcessors: [new BatchSpanProcessor(exporter)] });
  const tracer = provider.getTracer("go.etcd.io/etcd");
  const context = new AsyncLocalStorage<Context>();
  const propagator = new CompositePropagator({ propagators: [new W3CTraceContextPropagator(), new W3CBaggagePropagator()] });

  const scope = (span: Span, parent: Context, server = false): TraceScope => {
    const current = trace.setSpan(parent, span);
    let ended = false;
    return {
      run: (action) => context.run(current, action),
      end: (error) => {
        if (ended) return;
        ended = true;
        if (server) {
          const code = error instanceof EtcdError ? error.status : error && typeof error === "object" && "code" in error && typeof error.code === "number" ? error.code : error ? 2 : 0;
          span.setAttribute("rpc.grpc.status_code", code);
          if (code) span.setStatus({ code: SpanStatusCode.ERROR });
        } else if (error) span.setStatus({ code: SpanStatusCode.ERROR });
        span.end();
      },
    };
  };

  return {
    server(path, metadata) {
      const [service = "", method = ""] = path.replace(/^\//, "").split("/");
      const parent = propagator.extract(ROOT_CONTEXT, metadata, defaultTextMapGetter);
      const span = tracer.startSpan(service + "/" + method, { kind: SpanKind.SERVER,
        attributes: { "rpc.system": "grpc", "rpc.service": service, "rpc.method": method } }, parent);
      return scope(span, parent, true);
    },
    async operation(name, attributes, action) {
      const parent = context.getStore() ?? ROOT_CONTEXT;
      const span = scope(tracer.startSpan(name, { attributes }, parent), parent);
      try { return await span.run(action); }
      catch (error) { span.end(error); throw error; }
      finally { span.end(); }
    },
    close: () => provider.shutdown(),
  };
}
