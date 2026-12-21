import * as grpc from "@grpc/grpc-js";
import { basename } from "node:path";
import { createSecureContext } from "node:tls";
import { unixAddress } from "../protocol/address.js";

export interface ClientTls {
  rootCertificates?: Buffer;
  privateKey?: Buffer;
  certificateChain?: Buffer;
  insecureSkipVerify?: boolean;
}

export interface Endpoint { address: string; credentials: grpc.ChannelCredentials; serverName?: string }

function secureCredentials(tls?: ClientTls): grpc.ChannelCredentials {
  if (!tls?.insecureSkipVerify) {
    return grpc.credentials.createSsl(tls?.rootCertificates ?? null, tls?.privateKey ?? null, tls?.certificateChain ?? null);
  }
  const context = createSecureContext({
    ...(tls.rootCertificates ? { ca: tls.rootCertificates } : {}),
    ...(tls.privateKey ? { key: tls.privateKey } : {}),
    ...(tls.certificateChain ? { cert: tls.certificateChain } : {}),
  });
  return grpc.credentials.createFromSecureContext(context, { rejectUnauthorized: false });
}

export function endpoint(value: string, tls?: ClientTls): Endpoint {
  if (Boolean(tls?.privateKey) !== Boolean(tls?.certificateChain)) throw new Error("Both client key and certificate are required");
  const socket = unixAddress(value);
  if (socket) {
    const secure = socket.secure || Boolean(tls);
    return { address: socket.path.startsWith("/") ? "unix://" + socket.path : "unix:" + socket.path,
      credentials: secure ? secureCredentials(tls) : grpc.credentials.createInsecure(),
      ...(secure ? { serverName: basename(socket.path) } : {}) };
  }
  const full = value.includes("://") ? value : "http://" + value;
  const url = new URL(full);
  if (!["http:", "https:"].includes(url.protocol) || !url.hostname || url.username || url.password ||
    url.pathname !== "/" || url.search || url.hash) throw new Error("Invalid etcd endpoint: " + value);
  if (url.protocol === "http:" && tls) throw new Error("TLS options require an https endpoint");
  const authority = full.match(/^[a-z][a-z0-9+.-]*:\/\/([^/?#]*)/i)?.[1];
  const explicitPort = authority?.match(/:(\d+)$/)?.[1];
  return {
    address: url.hostname + ":" + (explicitPort ?? "2379"),
    credentials: url.protocol === "https:" ? secureCredentials(tls) : grpc.credentials.createInsecure(),
  };
}
