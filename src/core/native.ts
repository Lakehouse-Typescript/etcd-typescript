import { createRequire } from "node:module";

interface NativeBindings {
  lock(fd: number): void;
  pinFile(fd: number): object;
  releaseFile(file: object): void;
  fdLimit(): number;
}

const require = createRequire(import.meta.url);

export function nativeBindings(): NativeBindings {
  try { return require("../../build/Release/etcd_lock.node") as NativeBindings; }
  catch (error) {
    throw new Error("The server requires the native file lock. Install Python and a C compiler, then run npm rebuild etcd-typescript.", { cause: error });
  }
}
