import * as grpc from "@grpc/grpc-js";
import { basename } from "node:path";
import { createSecureContext } from "node:tls";
import { EtcdError, RpcCode } from "../core/errors.js";
import { unixAddress } from "../protocol/address.js";

/** Certificates of a client, in PEM format: the contents of the files, not their paths. */
export interface ClientTls {
  /** The authorities that may sign the certificate of the server. */
  rootCertificates?: Buffer | undefined;
  /** The private key of the client. Needs `certificateChain`. */
  privateKey?: Buffer | undefined;
  /** The certificate of the client, for servers that ask for one. */
  certificateChain?: Buffer | undefined;
  /** Accept any server certificate. Only for tests: it allows others to read the traffic. */
  insecureSkipVerify?: boolean | undefined;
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
  if (Boolean(tls?.privateKey) !== Boolean(tls?.certificateChain)) throw new EtcdError(RpcCode.InvalidArgument, "Both client key and certificate are required");
  let socket: ReturnType<typeof unixAddress>;
  try { socket = unixAddress(value); }
  catch (cause) { throw new EtcdError(RpcCode.InvalidArgument, "Invalid etcd endpoint: " + value, { cause }); }
  if (socket) {
    const secure = socket.secure || Boolean(tls);
    return { address: socket.path.startsWith("/") ? "unix://" + socket.path : "unix:" + socket.path,
      credentials: secure ? secureCredentials(tls) : grpc.credentials.createInsecure(),
      ...(secure ? { serverName: basename(socket.path) } : {}) };
  }
  const full = value.includes("://") ? value : "http://" + value;
  if (!URL.canParse(full)) throw new EtcdError(RpcCode.InvalidArgument, "Invalid etcd endpoint: " + value);
  const url = new URL(full);
  if (url.username || url.password) throw new EtcdError(RpcCode.InvalidArgument, "Pass username and password as client options, not in an endpoint");
  if (!["http:", "https:"].includes(url.protocol) || !url.hostname ||
    url.pathname !== "/" || url.search || url.hash) throw new EtcdError(RpcCode.InvalidArgument, "Invalid etcd endpoint: " + value);
  if (url.protocol === "http:" && tls) throw new EtcdError(RpcCode.InvalidArgument, "TLS options require an https endpoint");
  const authority = full.match(/^[a-z][a-z0-9+.-]*:\/\/([^/?#]*)/i)?.[1];
  const explicitPort = authority?.match(/:(\d+)$/)?.[1];
  return {
    address: url.hostname + ":" + (explicitPort ?? "2379"),
    credentials: url.protocol === "https:" ? secureCredentials(tls) : grpc.credentials.createInsecure(),
  };
}
