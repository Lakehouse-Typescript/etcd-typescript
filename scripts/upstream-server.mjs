#!/usr/bin/env node
import { main } from "../dist/server/main.js";

const args = process.argv.slice(2);
if (!args.some((arg) => arg.startsWith("--bcrypt-cost"))) args.push("--bcrypt-cost=4");

try {
  await main(args, () => process.stdout.write(JSON.stringify({ level: "info", ts: new Date().toISOString(),
    caller: "scripts/upstream-server.mjs:8", msg: "ready to serve client requests" }) + "\n"));
} catch (error) {
  process.stderr.write((error instanceof Error ? error.message : String(error)) + "\n");
  process.exitCode = 1;
}
