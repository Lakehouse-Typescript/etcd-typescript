import { createHash } from "node:crypto";
import type { BoltView } from "../storage/bolt-db.js";
import type { Wire } from "./rpc.js";

const CHUNK_BYTES = 1024 * 1024;

/** The messages of a snapshot: the backend file in parts, and then its SHA-256 checksum. */
export async function* snapshotChunks(view: BoltView, header: Wire): AsyncGenerator<Wire> {
  try {
    const { size } = view, checksum = createHash("sha256");
    for (let offset = 0; offset < size; offset += CHUNK_BYTES) {
      const blob = await view.read(offset, Math.min(CHUNK_BYTES, size - offset));
      checksum.update(blob);
      yield { header, blob, remaining_bytes: String(size - offset - blob.length), version: "3.7.0" };
    }
    yield { blob: checksum.digest(), remaining_bytes: "0", version: "3.7.0" };
  } finally { view.close(); }
}
