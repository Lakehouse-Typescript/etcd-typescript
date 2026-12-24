import { createRequire } from "node:module";
import { EtcdServerError } from "./errors.js";

interface NativeBindings {
  lock(fd: number): void;
  /** Locks a bbolt file against etcd and `etcdutl`. */
  lockDatabase(fd: number): void;
  pinFile(fd: number): object;
  releaseFile(file: object): void;
  fdLimit(): number;
}

const require = createRequire(import.meta.url);

/** Loads the compiled file lock. Call it when a member needs the lock, so that imports and `etcd-ts --help` work without one. */
export function nativeBindings(): NativeBindings {
  try { return require("../../build/Release/etcd_lock.node") as NativeBindings; }
  catch (cause) {
    throw new EtcdServerError("FILE_LOCK_UNAVAILABLE", "The server requires the native file lock. Install Python and a C compiler, then run npm rebuild etcd-typescript.", { cause });
  }
}
