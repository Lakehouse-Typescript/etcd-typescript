import { lookup, reverse } from "node:dns/promises";
import { X509Certificate } from "node:crypto";
import type { PeerCertificate, TLSSocket } from "node:tls";
import { acceptCertificate } from "../core/revocation.js";
import type { PeerTls } from "./peer.js";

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
    else { onRejected?.(new Error("Client certificate does not match peer address")); socket.destroy(); }
  }, (error: Error) => { onRejected?.(error); socket.destroy(); });
}
