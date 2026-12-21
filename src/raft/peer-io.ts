import type { ClientRequest, ServerResponse } from "node:http";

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
