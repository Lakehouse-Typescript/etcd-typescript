import { crc32c } from "../core/hash.js";
import { BoltReader } from "./bolt.js";

export function hashBackend(data: Buffer): number {
  const backend = new BoltReader(data);
  let hash = 0;
  for (const name of backend.bucketNames()) {
    hash = crc32c(Buffer.from(name), hash);
    for (const { key, value } of backend.bucket(name)) {
      if (name === "meta" && ["consistent_index", "term", "storageVersion"].includes(key.toString())) continue;
      hash = crc32c(value, crc32c(key, hash));
    }
  }
  return hash;
}
