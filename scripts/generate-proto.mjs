import { mkdir, readFile, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("..", import.meta.url));
const files = [
  "etcdserverpb/rpc.proto", "mvccpb/kv.proto", "authpb/auth.proto",
  "v3lockpb/v3lock.proto", "v3electionpb/v3election.proto",
];

function stripOptions(source) {
  const options = /^[ \t]*option\s+\([\w.]+\)\s*=/gm;
  let result = "", offset = 0;
  for (let match; (match = options.exec(source));) {
    result += source.slice(offset, match.index);
    let depth = 0, quote = "", escaped = false, i = options.lastIndex;
    for (; i < source.length; i++) {
      const char = source[i];
      if (quote) {
        if (escaped) escaped = false;
        else if (char === "\\") escaped = true;
        else if (char === quote) quote = "";
      } else if (char === '"' || char === "'") quote = char;
      else if (char === "{") depth++;
      else if (char === "}") depth--;
      else if (char === ";" && depth === 0) break;
    }
    if (i === source.length) throw new Error("Unterminated protobuf option");
    offset = i + 1;
    options.lastIndex = offset;
  }
  return result + source.slice(offset);
}

for (const file of files) {
  let source = await readFile(join(root, "upstream/v3.7.0", file), "utf8");
  source = source
    .replace(/^import "(?:google\/|protoc-gen-openapiv2\/|etcd\/api\/versionpb\/)[^"]+";\r?\n/gm, "")
    .replaceAll('"etcd/api/', '"')
    .replace(/[ \t]*\[\(versionpb\.[^\]]+\]/g, "");
  source = stripOptions(source);
  const output = join(root, "proto", file);
  await mkdir(dirname(output), { recursive: true });
  await writeFile(output, source);
}
