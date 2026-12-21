import type * as grpc from "@grpc/grpc-js";
import * as http2 from "node:http2";
import type { Gateway } from "./gateway.js";

export function http2Listener(server: grpc.Server): http2.Http2Server {
  const servers = (server as unknown as { http2Servers?: Map<http2.Http2Server, unknown> }).http2Servers;
  const listener = servers?.size === 1 ? servers.keys().next().value : undefined;
  if (!listener) throw new Error("The gRPC HTTP/2 listener is unavailable");
  return listener;
}

export function attachHttp2Gateway(server: grpc.Server, gateway: Gateway): void {
  // The connection injector owns the HTTP/2 server. Preserve its gRPC dispatcher
  // and route each stream independently so a connection can carry both protocols.
  const listener = http2Listener(server);
  const dispatch = listener.listeners("stream");
  if (dispatch.length !== 1) throw new Error("The gRPC HTTP/2 listener is unavailable");
  listener.removeListener("stream", dispatch[0]!);
  listener.on("stream", (stream, headers, flags, rawHeaders) => {
    if (/^application\/grpc(?:[+;]|$)/i.test(headers["content-type"] ?? "")) {
      dispatch[0]!.call(listener, stream, headers, flags, rawHeaders);
      return;
    }
    const serverStream = stream as http2.ServerHttp2Stream;
    const request = new http2.Http2ServerRequest(serverStream, headers, {}, rawHeaders);
    const response = new http2.Http2ServerResponse(serverStream);
    gateway.handleRequest(request, response);
  });
}
