#!/usr/bin/env node
import { main } from "../dist/server/main.js";

try {
  await main();
} catch (error) {
  process.stderr.write((error instanceof Error ? error.message : String(error)) + "\n");
  process.exitCode = 1;
}
