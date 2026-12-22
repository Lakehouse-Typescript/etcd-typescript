import { spawnSync } from "node:child_process";

const required = process.argv.includes("--required");
const gyp = process.env.npm_config_node_gyp;
const command = gyp ? process.execPath : process.platform === "win32" ? "node-gyp.cmd" : "node-gyp";
const args = gyp ? [gyp, "rebuild"] : ["rebuild"];
const result = spawnSync(command, args, {
  stdio: required ? "inherit" : "pipe",
  shell: !gyp && process.platform === "win32",
});

if (result.status !== 0) {
  if (required) process.exit(result.status ?? 1);
  console.warn("The client is available. Install Python and a C compiler to build the server's native file lock, then run npm rebuild etcd-typescript.");
}
