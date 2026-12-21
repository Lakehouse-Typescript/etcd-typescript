import * as loader from "@grpc/proto-loader";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const directory = fileURLToPath(new URL("../proto/", import.meta.url));
const definitions = loader.loadSync([
  join(directory, "etcdserverpb/rpc.proto"),
  join(directory, "v3lockpb/v3lock.proto"),
  join(directory, "v3electionpb/v3election.proto"),
], { includeDirs: [directory], keepCase: true });
const message = Object.values(definitions).find((definition) => definition.format === "Protocol Buffer 3 DescriptorProto");
if (!message) throw new Error("No protocol descriptors found");

function varint(value) {
  const bytes = [];
  while (value > 127) {
    bytes.push((value & 127) | 128);
    value = Math.floor(value / 128);
  }
  bytes.push(value);
  return Buffer.from(bytes);
}

const set = Buffer.concat(message.fileDescriptorProtos.flatMap((file) =>
  [Buffer.from([0x0a]), varint(file.length), file]));
await writeFile(join(directory, "etcd-v3.protoset"), set);
