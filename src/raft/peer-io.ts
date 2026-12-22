import type { ClientRequest, IncomingMessage, ServerResponse } from "node:http";

export function peerTimeout(value?: number): number {
  if (value !== undefined && (!Number.isSafeInteger(value) || value < 0 || value > 2_147_483_647)) {
    throw new Error("Invalid Raft connection timeout");
  }
  return Math.max(5000, value ?? 5000);
}

export function writePeer(response: ServerResponse, data: Buffer, timeout: number): Promise<void> {
  return new Promise((resolve, reject) => {
    const closed = () => { clearTimeout(timer); reject(new Error("Raft stream closed")); };
    const timer = setTimeout(() => {
      const error = new Error("Raft write timed out");
      response.off("close", closed); response.destroy(); reject(error);
    }, timeout);
    timer.unref();
    response.write(data, (error) => {
      clearTimeout(timer);
      response.off("close", closed);
      if (error) reject(error); else resolve();
    });
    response.once("close", closed);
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
