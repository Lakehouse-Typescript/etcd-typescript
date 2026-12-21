import type { HeapProfiler, Profiler, Runtime } from "node:inspector";
import { Session } from "node:inspector/promises";
import type * as http from "node:http";
import type * as http2 from "node:http2";
import type { EventEmitter } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import { gzipSync } from "node:zlib";
import { encodeBytes, encodeVarints } from "../protocol/wire.js";

type Request = http.IncomingMessage | http2.Http2ServerRequest;
interface Response extends EventEmitter {
  readonly destroyed: boolean;
  readonly writableEnded: boolean;
  writeHead(status: number, headers?: Record<string, string>): unknown;
  end(chunk?: string | Buffer): unknown;
}
type Frame = Runtime.CallFrame;
interface ProfileNode { frame: Frame; parent?: number }
interface Sample { stack: number[]; values: bigint[] }
interface HeapNode extends HeapProfiler.SamplingHeapProfileNode { id: number; children: HeapNode[] }
interface HeapSnapshot extends HeapProfiler.SamplingHeapProfile {
  head: HeapNode;
}

let session: Session | undefined;
let lifetime: AbortController | undefined;
let references = 0;
let lifecycle = Promise.resolve();
let cpuTask: Promise<void> | undefined;

function schedule(action: () => Promise<void>): Promise<void> {
  const next = lifecycle.then(action);
  lifecycle = next.catch(() => {});
  return next;
}

export function acquireProfiler(): Promise<void> {
  return schedule(async () => {
    if (!session) {
      const connection = new Session();
      connection.connect();
      try { await connection.post("HeapProfiler.startSampling", { samplingInterval: 32768 }); }
      catch (error) { connection.disconnect(); throw error; }
      session = connection;
      lifetime = new AbortController();
    }
    references++;
  });
}

export function releaseProfiler(): Promise<void> {
  return schedule(async () => {
    if (!session || --references > 0) return;
    lifetime?.abort();
    await cpuTask;
    const connection = session;
    session = undefined;
    lifetime = undefined;
    try { await connection.post("HeapProfiler.stopSampling"); }
    finally { connection.disconnect(); }
  });
}

function stackFor(id: number, nodes: ReadonlyMap<number, ProfileNode>): number[] {
  const stack: number[] = [];
  for (let current: number | undefined = id; current !== undefined && stack.length < nodes.size;) {
    const node = nodes.get(current);
    if (!node) break;
    if (node.frame.functionName !== "(root)") stack.push(current);
    current = node.parent;
  }
  return stack;
}

function encodeProfile(
  nodes: ReadonlyMap<number, ProfileNode>, samples: Sample[], types: Array<[string, string]>,
  period: [string, string, bigint], time: bigint, duration: bigint,
): Buffer {
  const strings = [""], indices = new Map<string, number>([["", 0]]);
  const intern = (value: string): bigint => {
    let index = indices.get(value);
    if (index === undefined) { index = strings.length; strings.push(value); indices.set(value, index); }
    return BigInt(index);
  };
  const valueType = (type: string, unit: string): Buffer =>
    encodeVarints([[1, intern(type)], [2, intern(unit)]]);
  const parts: Buffer[] = types.map(([type, unit]) => encodeBytes(1, valueType(type, unit)));
  const used = new Set<number>();
  for (const sample of samples) {
    if (!sample.stack.length) continue;
    for (const id of sample.stack) used.add(id);
    const fields = [
      ...sample.stack.map((id) => encodeVarints([[1, BigInt(id)]])),
      ...sample.values.map((value) => encodeVarints([[2, value]])),
    ];
    parts.push(encodeBytes(2, Buffer.concat(fields)));
  }
  for (const id of used) {
    const frame = nodes.get(id)!.frame;
    const line = BigInt(Math.max(0, frame.lineNumber + 1));
    const functionName = intern(frame.functionName || "(anonymous)");
    const filename = intern(frame.url || "(native)");
    const fn = encodeVarints([[1, BigInt(id)], [2, functionName], [3, functionName], [4, filename], [5, line]]);
    const location = Buffer.concat([
      encodeVarints([[1, BigInt(id)]]),
      encodeBytes(4, encodeVarints([[1, BigInt(id)], [2, line]])),
    ]);
    parts.push(encodeBytes(4, location), encodeBytes(5, fn));
  }
  const periodType = valueType(period[0], period[1]), defaultType = intern(types.at(-1)![0]);
  parts.push(...strings.map((value) => encodeBytes(6, Buffer.from(value))));
  parts.push(encodeVarints([[9, time], [10, duration]]), encodeBytes(11, periodType),
    encodeVarints([[12, period[2]], [14, defaultType]]));
  return gzipSync(Buffer.concat(parts));
}

function cpuProfile(profile: Profiler.Profile): Buffer {
  const nodes = new Map<number, ProfileNode>();
  for (const node of profile.nodes) nodes.set(node.id, { frame: node.callFrame });
  for (const node of profile.nodes) {
    for (const child of node.children ?? []) {
      const entry = nodes.get(child);
      if (entry) entry.parent = node.id;
    }
  }
  const counts = new Map<number, [bigint, bigint]>();
  for (const [index, id] of (profile.samples ?? []).entries()) {
    if (nodes.get(id)?.frame.functionName === "(idle)") continue;
    const count = counts.get(id) ?? [0n, 0n];
    count[0]++;
    count[1] += BigInt(Math.max(1, profile.timeDeltas?.[index] ?? 1000)) * 1000n;
    counts.set(id, count);
  }
  const samples: Sample[] = [];
  for (const [id, values] of counts) samples.push({ stack: stackFor(id, nodes), values });
  const duration = BigInt(Math.max(0, Math.round(profile.endTime - profile.startTime))) * 1000n;
  const time = BigInt(Date.now()) * 1_000_000n - duration;
  return encodeProfile(nodes, samples, [["samples", "count"], ["cpu", "nanoseconds"]],
    ["cpu", "nanoseconds", 1_000_000n], time, duration);
}

function heapNodes(profile: HeapSnapshot): Map<number, ProfileNode> {
  const nodes = new Map<number, ProfileNode>();
  const pending: Array<{ node: HeapNode; parent?: number }> = [{ node: profile.head }];
  while (pending.length) {
    const { node, parent } = pending.pop()!;
    nodes.set(node.id, { frame: node.callFrame, ...(parent === undefined ? {} : { parent }) });
    for (const child of node.children) pending.push({ node: child, parent: node.id });
  }
  return nodes;
}

function heapSizes(profile: HeapSnapshot): Map<number, bigint> {
  const sizes = new Map<number, bigint>(), pending = [profile.head];
  while (pending.length) {
    const node = pending.pop()!;
    if (node.selfSize > 0) sizes.set(node.id, BigInt(Math.round(node.selfSize)));
    pending.push(...node.children);
  }
  return sizes;
}

function heapResult(profile: HeapSnapshot, previous: HeapSnapshot | undefined, time: bigint, duration: bigint,
  debug: boolean): string | Buffer {
  const nodes = heapNodes(profile), sizes = heapSizes(profile);
  if (previous) {
    for (const [id, node] of heapNodes(previous)) if (!nodes.has(id)) nodes.set(id, node);
    for (const [id, size] of heapSizes(previous)) sizes.set(id, (sizes.get(id) ?? 0n) - size);
  }
  const samples: Sample[] = [];
  for (const [id, size] of sizes) if (size) samples.push({ stack: stackFor(id, nodes), values: [size] });
  if (debug) {
    const rows = [...sizes].sort((a, b) => Number(b[1] - a[1])).slice(0, 100).map(([id, size]) => {
      const frame = nodes.get(id)!.frame;
      return size + " bytes " + (frame.functionName || "(anonymous)") + " " + frame.url + ":" + (frame.lineNumber + 1);
    });
    return "Sampled heap allocations\n" + rows.join("\n") + "\n";
  }
  return encodeProfile(nodes, samples, [["inuse_space", "bytes"]], ["space", "bytes", 32768n], time, duration);
}

async function waitSeconds(seconds: number, signal: AbortSignal): Promise<void> {
  let remaining = seconds * 1000;
  while (remaining > 0) {
    const interval = Math.min(remaining, 2_147_483_647);
    await delay(interval, undefined, { signal });
    remaining -= interval;
  }
}

function reply(response: Response, status: number, value: string | Buffer, headers: Record<string, string>): void {
  if (!response.destroyed && !response.writableEnded) {
    response.writeHead(status, { "x-content-type-options": "nosniff", ...headers });
    response.end(value);
  }
}

export async function handleProfiler(request: Request, response: Response, url: URL): Promise<void> {
  const path = url.pathname.slice("/debug/pprof".length);
  const plain = { "content-type": "text/plain; charset=utf-8" };
  const failure = (status: number, message: string) => reply(response, status, message + "\n", { ...plain, "x-go-pprof": "1" });
  if (path === "") { reply(response, 301, "", { location: "/debug/pprof/" }); return; }
  if (request.method !== "GET" && !(path === "/symbol" && request.method === "POST")) {
    reply(response, 405, "Method Not Allowed\n", { ...plain, allow: path === "/symbol" ? "GET, POST" : "GET" });
    return;
  }
  if (path === "/") {
    reply(response, 200, '<!doctype html><html><head><title>/debug/pprof/</title></head><body><h1>/debug/pprof/</h1><ul>' +
      ["cmdline", "profile", "heap", "symbol"].map((name) => '<li><a href="' + name + '">' + name + "</a></li>").join("") +
      "</ul></body></html>", { "content-type": "text/html; charset=utf-8" });
    return;
  }
  if (path === "/cmdline") { reply(response, 200, process.argv.join("\0"), plain); return; }
  if (path === "/symbol") {
    request.resume();
    reply(response, 200, "num_symbols: 0\n", plain);
    return;
  }
  if (path !== "/profile" && path !== "/heap") { failure(404, "Unknown profile"); return; }
  const connection = session, life = lifetime;
  if (!connection || !life) { failure(503, "Profiler is unavailable"); return; }
  const cancellation = new AbortController();
  const signal = AbortSignal.any([cancellation.signal, life.signal]);
  const cancel = () => cancellation.abort();
  response.once("close", cancel);
  try {
    if (path === "/profile") {
      if (cpuTask) { failure(500, "Could not enable CPU profiling: a profile is already running"); return; }
      const raw = url.searchParams.get("seconds") ?? "";
      const parsed = /^\d+$/.test(raw) ? Number(raw) : 0;
      const seconds = Number.isSafeInteger(parsed) && parsed > 0 ? parsed : 30;
      const work = (async () => {
        await connection.post("Profiler.enable");
        try {
          await connection.post("Profiler.start");
          try { await waitSeconds(seconds, signal); }
          catch (error) { if (!signal.aborted) throw error; }
          const { profile } = await connection.post("Profiler.stop");
          if (!signal.aborted) reply(response, 200, cpuProfile(profile), {
            "content-type": "application/octet-stream", "content-disposition": 'attachment; filename="profile"',
          });
        } finally { await connection.post("Profiler.disable"); }
      })();
      cpuTask = work.then(() => {}, () => {});
      try { await work; } finally { cpuTask = undefined; }
      return;
    }
    const secondsRaw = url.searchParams.get("seconds");
    const debug = Number(url.searchParams.get("debug") ?? "0") !== 0;
    if (secondsRaw) {
      if (!/^\d+$/.test(secondsRaw) || !Number.isSafeInteger(Number(secondsRaw)) || Number(secondsRaw) <= 0) {
        failure(400, 'invalid value for "seconds" - must be a positive integer'); return;
      }
      if (debug) { failure(400, "seconds and debug params are incompatible"); return; }
    }
    if (Number(url.searchParams.get("gc")) > 0) await connection.post("HeapProfiler.collectGarbage");
    const time = BigInt(Date.now()) * 1_000_000n;
    const first = (await connection.post("HeapProfiler.getSamplingProfile")).profile as HeapSnapshot;
    let previous: HeapSnapshot | undefined;
    if (secondsRaw) {
      previous = first;
      try { await waitSeconds(Number(secondsRaw), signal); }
      catch (error) { if (signal.aborted) return; throw error; }
    }
    const current = previous ? (await connection.post("HeapProfiler.getSamplingProfile")).profile as HeapSnapshot : first;
    const duration = BigInt(Date.now()) * 1_000_000n - time;
    const result = heapResult(current, previous, time, previous ? duration : 0n, debug);
    reply(response, 200, result, debug ? plain : {
      "content-type": "application/octet-stream", "content-disposition": 'attachment; filename="heap"',
    });
  } catch (error) {
    if (!signal.aborted) failure(500, error instanceof Error ? error.message : String(error));
  } finally { response.off("close", cancel); }
}
