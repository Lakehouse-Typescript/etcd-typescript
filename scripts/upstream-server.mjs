#!/usr/bin/env node
import { main } from "../dist/server/main.js";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const args = process.argv.slice(2);
if (!args.some((arg) => arg.startsWith("--bcrypt-cost"))) args.push("--bcrypt-cost=4");
if (!args.some((arg) => /^--(?:data-dir|config-file)(?:=|$)/.test(arg)) && !process.env.ETCD_DATA_DIR && !process.env.ETCD_CONFIG_FILE) {
  const directory = mkdtempSync(join(tmpdir(), "etcd-default-"));
  args.push("--data-dir", directory);
  process.once("exit", () => rmSync(directory, { recursive: true, force: true }));
}

try {
  await main(args, () => process.stdout.write(JSON.stringify({ level: "info", ts: new Date().toISOString(),
    caller: "scripts/upstream-server.mjs:8", msg: "ready to serve client requests" }) + "\n"));
} catch (error) {
  process.stderr.write((error instanceof Error ? error.message : String(error)) + "\n");
  process.exitCode = 1;
}
