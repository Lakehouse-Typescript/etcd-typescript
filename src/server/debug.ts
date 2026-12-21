import { createRequire } from "node:module";
import { getHeapStatistics } from "node:v8";
import { PerformanceObserver } from "node:perf_hooks";
import type { Raft } from "../raft/node.js";

const require = createRequire(import.meta.url);
const platform = require("../../build/Release/etcd_lock.node") as { fdLimit(): number };
let collections = 0;
const observer = new PerformanceObserver((items) => { collections += items.getEntries().length; });
observer.observe({ entryTypes: ["gc"] });

export function debugVariables(raft: Raft): Record<string, unknown> {
  const heap = getHeapStatistics(), memory = process.memoryUsage();
  return {
    cmdline: process.argv,
    file_descriptor_limit: platform.fdLimit(),
    memstats: { ...heap, ...memory, Alloc: memory.heapUsed, HeapAlloc: memory.heapUsed,
      HeapSys: memory.heapTotal, HeapIdle: memory.heapTotal - memory.heapUsed, Sys: memory.rss, NumGC: collections },
    "raft.status": raft.debugStatus(),
  };
}
