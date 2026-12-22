import { appendFileSync, closeSync, openSync } from "node:fs";
import { LogRotation } from "./log-rotation.js";

const levels = ["debug", "info", "warn", "error", "panic", "fatal"] as const;
type Level = typeof levels[number];

function eventLevel(event: string): Level {
  if (event === "raft.shutdown_transfer_failed") return "warn";
  if (event.endsWith("_failed")) return "error";
  if (event === "raft.quorum_lost" || event.endsWith("_slow") || event === "config.deprecated" || event === "peer.tls_rejected") return "warn";
  if (["server.started", "server.ready", "server.serving", "storage.bootstrap_skipped", "raft.snapshot_saved", "raft.snapshot_sent"].includes(event)) return "info";
  return "debug";
}

const messages: Record<string, string> = {
  "server.started": "starting an etcd server",
  "server.ready": "ready to serve client requests",
  "server.serving": "serving client traffic",
  "storage.bootstrap_skipped": "Skipping defragmentation",
  "grpc.request_slow": "request stats",
  "peer.tls_rejected": "rejected connection on peer endpoint",
  "raft.shutdown_transfer_failed": "leadership transfer failed",
  "raft.snapshot_saved": "saved snapshot to disk",
  "raft.snapshot_sent": "sent database snapshot",
};

function caller(boundary: (event: string, fields: Record<string, unknown>) => void): string {
  const trace = {} as { stack?: string };
  Error.captureStackTrace(trace, boundary);
  const location = /(?:file:\/\/\/|\/|[A-Za-z]:\\)([^()]*?):(\d+):\d+\)?$/.exec(trace.stack?.split("\n")[1]?.trim() ?? "");
  return location ? location[1]!.split(/[\\/]/).slice(-2).join("/") + ":" + location[2] : "server/logging.js:0";
}

export function serverLogger(options: { level?: string; format?: string; outputs?: readonly string[]; debug?: boolean; logger?: string;
  rotation?: boolean; rotationConfig?: string } = {}):
  (event: string, fields: Record<string, unknown>) => void {
  const level = options.debug ? "debug" : options.level ?? "info", format = options.format ?? "json";
  const threshold = levels.indexOf(level as Level);
  if (threshold < 0) throw new Error("Invalid log level");
  if (format !== "json" && format !== "console") throw new Error("Invalid log format");
  if (options.logger && options.logger !== "zap") throw new Error("Invalid logger");
  const outputs = [...new Set(options.outputs?.length ? options.outputs : ["stderr"])];
  const files = outputs.filter((output) => !["default", "stderr", "stdout"].includes(output));
  if (options.rotation && files.length !== 1) throw new Error("Log rotation requires one file output");
  const rotation = options.rotation ? new LogRotation(files[0]!, options.rotationConfig) : undefined;
  for (const output of outputs) {
    if (["default", "stderr", "stdout"].includes(output)) continue;
    const fd = openSync(output, "a", 0o640);
    closeSync(fd);
  }
  return function writeLog(event, fields) {
    const severity = eventLevel(event);
    if (levels.indexOf(severity) < threshold) return;
    const time = new Date().toISOString();
    const line = format === "json"
      ? JSON.stringify({ level: severity, ts: time, caller: caller(writeLog), msg: messages[event] ?? event, time, event, ...fields }) + "\n"
      : [time, severity.toUpperCase(), messages[event] ?? event, JSON.stringify(fields)].join("\t") + "\n";
    for (const output of outputs) {
      if (output === "stdout") process.stdout.write(line);
      else if (output === "stderr" || output === "default") process.stderr.write(line);
      else {
        try { rotation?.beforeWrite(Buffer.byteLength(line)); appendFileSync(output, line); }
        catch (error) { process.stderr.write((error instanceof Error ? error.message : String(error)) + "\n"); }
      }
    }
  };
}
