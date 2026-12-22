import type * as grpc from "@grpc/grpc-js";
import { constants, type ServerHttp2Stream, type Http2Session } from "node:http2";
import { http2Listener } from "./http2-gateway.js";

interface SessionPolicy { streams: number; grpc: boolean; lastPing: number; lastBytes: number; strikes: number; written: boolean }

export function enforceKeepalive(server: grpc.Server, minTimeMs: number, grpcOnly: boolean): void {
  const sessions = new WeakMap<Http2Session, SessionPolicy>();
  const listener = http2Listener(server);
  const policy = (session: Http2Session): SessionPolicy => {
    let state = sessions.get(session);
    if (!state) {
      state = { streams: 0, grpc: grpcOnly, lastPing: 0, lastBytes: 0, strikes: 0, written: false };
      sessions.set(session, state);
    }
    return state;
  };
  listener.on("session", (session) => {
    const state = policy(session);
    session.on("ping", () => {
      const now = performance.now();
      const bytes = session.socket.bytesWritten;
      // HTTP/2 can split a single write across many frames while a response is in flight.
      // Ignore small control frames, including the acknowledgement for the previous ping.
      const sendingData = bytes - state.lastBytes > 64;
      state.lastBytes = bytes;
      if (state.grpc) {
        if (state.written || sendingData) { state.strikes = 0; state.written = false; }
        else if (state.lastPing && now - state.lastPing < (state.streams ? minTimeMs : 7_200_000)) state.strikes++;
        if (state.strikes > 2 && !session.destroyed) {
          session.goaway(constants.NGHTTP2_ENHANCE_YOUR_CALM, 0, Buffer.from("too_many_pings"));
          const timer = setTimeout(() => session.destroy(), 10);
          timer.unref();
        }
      }
      state.lastPing = now;
    });
  });
  listener.prependListener("stream", (stream, headers) => {
    if (!/^application\/grpc(?:[+;]|$)/i.test(headers["content-type"] ?? "") || !stream.session) return;
    const state = policy(stream.session);
    state.grpc = true;
    state.streams++;
    stream.once("close", () => { state.streams--; });
    const writable = stream as ServerHttp2Stream;
    for (const name of ["respond", "write", "end"] as const) {
      const original = writable[name];
      Object.defineProperty(writable, name, { configurable: true, value: function (this: ServerHttp2Stream, ...args: unknown[]) {
        state.written = true;
        return Reflect.apply(original, this, args);
      } });
    }
  });
}
