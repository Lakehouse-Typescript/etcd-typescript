import { spawn } from "node:child_process";
import { access } from "node:fs/promises";

const binary = process.env.ETCD_LAST_RELEASE_BINARY;
if (!binary) {
  process.stderr.write("Set ETCD_LAST_RELEASE_BINARY to the previous minor release server\n");
  process.exit(1);
}
await access(binary);
const pattern = [
  "a mixed cluster survives removal", "upstream and TypeScript members replicate writes",
  "membership changes and rejections are shared", "upstream snapshots catch up", "TypeScript snapshots catch up",
  "share authentication tokens and lease renewals", "peer hash requests match", "lease checkpoints and renewals are shared",
].join("|");
const child = spawn(process.execPath, ["--test", "--test-concurrency=1", "--test-name-pattern=" + pattern, "test/mixed.test.mjs"], {
  stdio: "inherit", env: { ...process.env, ETCD_REFERENCE_BINARY: binary },
});
child.once("error", (error) => { process.stderr.write(error.message + "\n"); process.exitCode = 1; });
child.once("exit", (code) => { process.exitCode = code ?? 1; });
