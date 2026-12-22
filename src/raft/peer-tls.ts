import { lookup, reverse } from "node:dns/promises";
import { X509Certificate } from "node:crypto";
import { isIP } from "node:net";
import { Agent, type RequestOptions } from "node:https";
import { checkServerIdentity, connect, type ConnectionOptions, type PeerCertificate, type TLSSocket } from "node:tls";
import { acceptCertificate } from "../core/revocation.js";
import { verifySelfIssuedCertificate } from "../core/certificates.js";
import type { PeerTls } from "./peer.js";

export class PeerHttpsAgent extends Agent {
  private readonly pending = new Set<TLSSocket>();

  override destroy(): void {
    for (const socket of this.pending) socket.destroy();
    super.destroy();
  }

  override createConnection(options: RequestOptions, callback?: (error: Error | null, socket: import("node:stream").Duplex) => void): undefined {
    if (!callback) throw new Error("A peer connection callback is required");
    const check = options.checkServerIdentity ?? checkServerIdentity;
    const tlsOptions = { ...options, host: options.hostname ?? options.host, port: Number(options.port ?? 443),
      ...(options.servername && isIP(options.servername) ? { servername: "" } : {}),
      path: options.socketPath, rejectUnauthorized: false, checkServerIdentity: () => undefined } as ConnectionOptions;
    const socket = connect(tlsOptions);
    this.pending.add(socket);
    let complete = false;
    const finish = (error: Error | null) => {
      if (complete) return;
      complete = true;
      this.pending.delete(socket);
      clearTimeout(timer);
      if (error) { callback(error, socket); socket.destroy(); }
      else { socket.off("error", failed); socket.off("close", closed); callback(null, socket); }
    };
    const failed = (error: Error) => finish(error);
    const closed = () => finish(new Error("Peer TLS connection closed"));
    const timer = setTimeout(() => finish(new Error("Peer TLS handshake timed out")), 10_000);
    timer.unref();
    socket.once("error", failed);
    socket.once("close", closed);
    socket.once("secureConnect", () => {
      try {
        const certificate = socket.getPeerCertificate(true);
        const authorization: unknown = socket.authorizationError;
        const selfIssued = !socket.authorized && authorization === "DEPTH_ZERO_SELF_SIGNED_CERT" &&
          verifySelfIssuedCertificate(certificate.raw, options.ca, "server");
        if (!socket.authorized && !selfIssued) {
          finish(authorization instanceof Error ? authorization : new Error(String(authorization ?? "Peer certificate is not authorized")));
          return;
        }
        const host = options.servername || options.hostname || options.host;
        if (!host || !certificate.raw) { finish(new Error("Peer certificate or hostname is unavailable")); return; }
        const name = host.replace(/^\[|\]$/g, "");
        if (selfIssued && !(isIP(name) ? /(?:^|, )IP Address:/.test(certificate.subjectaltname ?? "") :
          /(?:^|, )DNS:/.test(certificate.subjectaltname ?? ""))) { finish(new Error("Peer certificate has no matching subject alternative name")); return; }
        finish(check(name, certificate) ?? null);
      } catch (error) {
        finish(error instanceof Error ? error : new Error(String(error)));
      }
    });
    return undefined;
  }
}

export function verifyPeerClient(socket: TLSSocket, ca: Buffer): Error | undefined {
  if (socket.authorized) return undefined;
  const error: unknown = socket.authorizationError;
  if (error === "DEPTH_ZERO_SELF_SIGNED_CERT" && verifySelfIssuedCertificate(socket.getPeerCertificate(true).raw, ca, "client")) return undefined;
  return error instanceof Error ? error : new Error(String(error ?? "Peer certificate is not authorized"));
}

export function peerIdentityError(error: NodeJS.ErrnoException, host: string, certificate: PeerCertificate): Error {
  if (error.code !== "ERR_TLS_CERT_ALTNAME_INVALID") return error;
  const alternativeNames = certificate.subjectaltname ?? "";
  const kind = isIP(host) ? "IP Address" : "DNS";
  const names = [...alternativeNames.matchAll(new RegExp(`(?:^|, )${kind}:([^,]+)`, "g"))].map((match) => match[1]!);
  if (!names.length && isIP(host)) return new Error(`x509: cannot validate certificate for ${host} because it doesn't contain any IP SANs`);
  if (!names.length) return new Error(`x509: certificate is not valid for any names, but wanted to match ${host}`);
  if (names.length >= 100) return new Error(`x509: certificate is valid for ${names.length} ${isIP(host) ? "IP SANs" : "names"}, but none matched ${host}`);
  return new Error(`x509: certificate is valid for ${names.join(", ")}, not ${host}`);
}

function peerClientSanError(certificate: PeerCertificate, address: string): Error {
  const host = address.startsWith("::ffff:") && address.includes(".") ? address.slice(7) : address;
  const names = [...(certificate.subjectaltname ?? "").matchAll(/(?:^|, )DNS:([^,]+)/g)].map((match) => match[1]!);
  if (names.length) return new Error(`tls: ${JSON.stringify(host)} does not match any of DNSNames ${JSON.stringify(names)}`);
  const error = checkServerIdentity(host, certificate);
  return error ? peerIdentityError(error, host, certificate) : new Error("Client certificate does not match peer address");
}

export function peerTlsReporter(log?: (event: string, fields: Record<string, unknown>) => void):
  (error: Error, remoteAddress?: string) => void {
  const last = new Map<string, number>();
  return (error, remoteAddress) => {
    if (!log) return;
    const key = `${remoteAddress ?? ""}:${error.message}`, now = Date.now();
    if (now - (last.get(key) ?? 0) < 5000) return;
    if (last.size >= 1000) last.clear();
    last.set(key, now);
    log("peer.tls_rejected", { error: error.message, remoteAddress });
  };
}

export async function peerClientSanMatches(certificate: PeerCertificate, address: string): Promise<boolean> {
  if (!certificate.raw) return true;
  const names = [...(certificate.subjectaltname ?? "").matchAll(/(?:^|, )DNS:([^,]+)/g)].map((match) => match[1]!);
  const hasIp = /(?:^|, )IP Address:/.test(certificate.subjectaltname ?? "");
  if (!hasIp && !names.length) return true;
  const host = address.startsWith("::ffff:") && address.includes(".") ? address.slice(7) : address;
  if (hasIp) {
    try { if (new X509Certificate(certificate.raw).checkIP(host)) return true; }
    catch { /* DNS names can still match an address with a zone identifier. */ }
  }
  if (!names.length) return false;
  const exact = names.filter((name) => !name.startsWith("*."));
  const suffixes = names.filter((name) => name.startsWith("*.")).map((name) => name.slice(1));
  try {
    const reverseNames = await reverse(host);
    if (reverseNames.some((name) => {
      const normalized = name.replace(/\.$/, "");
      return exact.includes(normalized) || suffixes.some((suffix) => normalized.endsWith(suffix));
    })) return true;
  } catch { /* Forward lookup can still match the peer address. */ }
  for (const name of exact) {
    try {
      if ((await lookup(name, { all: true })).some((entry) => entry.address === host)) return true;
    } catch { /* Continue with the remaining certificate names. */ }
  }
  return false;
}

export function acceptPeerCertificate(socket: TLSSocket, tls: PeerTls, onRejected?: (error: Error) => void): void {
  if (!acceptCertificate(socket, tls.crlFile, tls, onRejected) || tls.skipClientSanVerification) return;
  const certificate = socket.getPeerCertificate();
  if (!certificate.raw) return;
  if (!socket.remoteAddress) { onRejected?.(new Error("Peer address unavailable")); socket.destroy(); return; }
  socket.pause();
  void peerClientSanMatches(certificate, socket.remoteAddress).then((matches) => {
    if (matches) socket.resume();
    else { onRejected?.(peerClientSanError(certificate, socket.remoteAddress!)); socket.destroy(); }
  }, (error: Error) => { onRejected?.(error); socket.destroy(); });
}
