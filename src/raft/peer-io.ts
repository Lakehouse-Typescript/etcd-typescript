import type { ClientRequest, IncomingMessage, ServerResponse } from "node:http";
import { EtcdServerError } from "../core/errors.js";

export function peerTimeout(value?: number): number {
  if (value !== undefined && (!Number.isSafeInteger(value) || value < 0 || value > 2_147_483_647)) {
    throw new EtcdServerError("INVALID_OPTIONS", "Invalid Raft connection timeout");
  }
  return Math.max(5000, value ?? 5000);
}

type PendingWrite = (error?: Error | null) => void;
const pendingWrites = new WeakMap<ServerResponse, Set<PendingWrite>>();

function closeWrites(this: ServerResponse): void {
  const writes = pendingWrites.get(this);
  if (writes) for (const finish of writes) finish(new Error("Raft stream closed"));
}

export function writePeer(response: ServerResponse, data: Buffer, timeout: number): Promise<void> {
  return new Promise((resolve, reject) => {
    if (response.destroyed || response.writableEnded) return reject(new Error("Raft stream closed"));
    let writes = pendingWrites.get(response);
    if (!writes) {
      writes = new Set();
      pendingWrites.set(response, writes);
      response.once("close", closeWrites);
    }
    const finish = (error?: Error | null) => {
      if (!writes.delete(finish)) return;
      clearTimeout(timer);
      if (!writes.size) {
        response.off("close", closeWrites);
        pendingWrites.delete(response);
      }
      if (error) reject(error); else resolve();
    };
    const timer = setTimeout(() => {
      finish(new Error("Raft write timed out"));
      response.destroy();
    }, timeout);
    timer.unref();
    writes.add(finish);
    try { response.write(data, finish); }
    catch (error) { finish(error as Error); }
  });
}

export function endPeer(request: ClientRequest, data: Buffer, timeout: number): void {
  const timer = setTimeout(() => request.destroy(new Error("Raft write timed out")), timeout);
  timer.unref();
  const clear = () => clearTimeout(timer);
  request.once("finish", clear);
  request.once("close", clear);
  request.end(data);
}

/** Data that is read while it is sent. */
export interface PeerBody { length: number; chunks(): AsyncIterable<Buffer> }

/** Sends the data in parts. The other member has the whole time limit for each of them. */
export async function streamPeer(request: ClientRequest, body: PeerBody, timeout: number): Promise<void> {
  try {
    for await (const chunk of body.chunks()) {
      await new Promise<void>((resolve, reject) => {
        const closed = () => { clearTimeout(timer); reject(new Error("Raft peer closed the connection")); };
        const timer = setTimeout(() => request.destroy(new Error("Raft write timed out")), timeout);
        request.once("close", closed);
        request.write(chunk, (error) => {
          clearTimeout(timer);
          request.off("close", closed);
          if (error) reject(error); else resolve();
        });
      });
    }
    request.end();
  } catch (error) { request.destroy(error as Error); }
}

export async function readPeerFrames(stream: IncomingMessage, receive: (frame: Buffer) => void): Promise<void> {
  const header = Buffer.allocUnsafe(8);
  let headerSize = 0, size = 0, received = 0;
  let chunks: Buffer[] = [];
  for await (const input of stream) {
    const chunk = Buffer.isBuffer(input) ? input : Buffer.from(input as Uint8Array);
    for (let offset = 0; offset < chunk.length;) {
      if (headerSize < 8) {
        const count = Math.min(8 - headerSize, chunk.length - offset);
        chunk.copy(header, headerSize, offset, offset + count);
        headerSize += count; offset += count;
        if (headerSize < 8) continue;
        const length = header.readBigUInt64BE();
        if (!length || length > 512n * 1024n * 1024n) throw new Error("Invalid Raft stream frame size");
        size = Number(length);
      }
      const count = Math.min(size - received, chunk.length - offset);
      if (count) chunks.push(chunk.subarray(offset, offset + count));
      received += count; offset += count;
      if (received === size) {
        receive(Buffer.concat(chunks, size));
        headerSize = 0; size = 0; received = 0; chunks = [];
      }
    }
  }
  if (headerSize || received) throw new Error("Incomplete Raft stream frame");
}
