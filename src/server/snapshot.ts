import type { Wire } from "./rpc.js";

export function* snapshotChunks(snapshot: Buffer, header: Wire): Generator<Wire> {
  const size = snapshot.length - 32;
  for (let offset = 0; offset < size; offset += 1024 * 1024) {
    const end = Math.min(size, offset + 1024 * 1024);
    yield { header, blob: snapshot.subarray(offset, end), remaining_bytes: String(size - end), version: "3.7.0" };
  }
  yield { blob: snapshot.subarray(size), remaining_bytes: "0", version: "3.7.0" };
}
