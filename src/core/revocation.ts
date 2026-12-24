import { readFileSync } from "node:fs";
import { X509Certificate } from "node:crypto";
import { isIP } from "node:net";
import { checkServerIdentity, type PeerCertificate, type TLSSocket } from "node:tls";
import { EtcdServerError } from "./errors.js";

interface DerValue { tag: number; start: number; end: number }
/** Limits which certificates are accepted. Use one of the two. */
export interface CertificateRestrictions {
  /** The common names that are accepted. */
  allowedCommonNames?: readonly string[];
  /** The host names that are accepted. */
  allowedHostnames?: readonly string[];
}

export function validateCertificateRestrictions(options?: CertificateRestrictions): void {
  if (options?.allowedCommonNames?.length && options.allowedHostnames?.length) {
    throw new EtcdServerError("INVALID_OPTIONS", "Certificate common names and hostnames are mutually exclusive");
  }
}

function certificateError(certificate: PeerCertificate, options?: CertificateRestrictions): Error | undefined {
  if (!options?.allowedCommonNames?.length && !options?.allowedHostnames?.length) return undefined;
  try {
    if (options.allowedCommonNames?.length) {
      const name = certificate.subject?.CN;
      if (typeof name === "string" && options.allowedCommonNames.includes(name)) return undefined;
    } else if (options.allowedHostnames?.length && certificate.raw) {
      const x509 = new X509Certificate(certificate.raw);
      if (options.allowedHostnames.some((host) => isIP(host) ? Boolean(x509.checkIP(host)) :
        Boolean(x509.checkHost(host, { subject: "never", partialWildcards: false, multiLabelWildcards: false })))) return undefined;
    }
  } catch (error) { return error instanceof Error ? error : new Error("Invalid client certificate"); }
  return new Error("client certificate authentication failed");
}

function value(bytes: Buffer, offset: number, limit: number): DerValue {
  if (offset + 2 > limit) throw new Error("Invalid certificate revocation list");
  const tag = bytes[offset++]!, first = bytes[offset++]!;
  let length = first;
  if (first & 0x80) {
    const size = first & 0x7f;
    if (!size || size > 4 || offset + size > limit) throw new Error("Invalid certificate revocation list");
    length = 0;
    for (let i = 0; i < size; i++) length = length * 256 + bytes[offset++]!;
  }
  if (offset + length > limit) throw new Error("Invalid certificate revocation list");
  return { tag, start: offset, end: offset + length };
}

function serial(bytes: Buffer): string {
  return bytes.toString("hex").replace(/^0+/, "").toLowerCase() || "0";
}

export function revokedSerials(data: Buffer): Set<string> {
  let bytes = data;
  const pem = /^-----BEGIN X509 CRL-----\s*([\s\S]*?)\s*-----END X509 CRL-----/.exec(data.toString());
  if (pem) bytes = Buffer.from(pem[1]!.replace(/\s/g, ""), "base64");
  const outer = value(bytes, 0, bytes.length);
  const list = value(bytes, outer.start, outer.end);
  if (outer.tag !== 0x30 || outer.end !== bytes.length || list.tag !== 0x30) throw new Error("Invalid certificate revocation list");
  let offset = list.start;
  let part = value(bytes, offset, list.end);
  if (part.tag === 0x02) { offset = part.end; part = value(bytes, offset, list.end); }
  if (part.tag !== 0x30) throw new Error("Invalid certificate revocation list");
  offset = part.end;
  part = value(bytes, offset, list.end);
  if (part.tag !== 0x30) throw new Error("Invalid certificate revocation list");
  offset = part.end;
  part = value(bytes, offset, list.end);
  if (part.tag !== 0x17 && part.tag !== 0x18) throw new Error("Invalid certificate revocation list");
  offset = part.end;
  const result = new Set<string>();
  if (offset === list.end) return result;
  part = value(bytes, offset, list.end);
  if (part.tag === 0x17 || part.tag === 0x18) {
    offset = part.end;
    if (offset === list.end) return result;
    part = value(bytes, offset, list.end);
  }
  if (part.tag === 0xa0) return result;
  if (part.tag !== 0x30) throw new Error("Invalid certificate revocation list");
  for (let entry = part.start; entry < part.end;) {
    const item = value(bytes, entry, part.end), number = value(bytes, item.start, item.end);
    if (item.tag !== 0x30 || number.tag !== 0x02 || number.start === number.end) throw new Error("Invalid certificate revocation list");
    result.add(serial(bytes.subarray(number.start, number.end)));
    entry = item.end;
  }
  return result;
}

export function revocationError(certificate: PeerCertificate, path: string): Error | undefined {
  try {
    const revoked = revokedSerials(readFileSync(path));
    let current: PeerCertificate | undefined = certificate;
    const seen = new Set<string>();
    while (current?.raw) {
      const number = serial(Buffer.from(current.serialNumber, "hex"));
      if (revoked.has(number)) return new Error("transport: certificate serial " + number + " revoked");
      if (seen.has(number)) break;
      seen.add(number);
      current = (current as PeerCertificate & { issuerCertificate?: PeerCertificate }).issuerCertificate;
    }
  } catch (error) { return error instanceof Error ? error : new Error("Invalid certificate revocation list"); }
  return undefined;
}

export function acceptCertificate(socket: TLSSocket, path?: string, restrictions?: CertificateRestrictions,
  onRejected?: (error: Error) => void): boolean {
  if (!path && !restrictions?.allowedCommonNames?.length && !restrictions?.allowedHostnames?.length) return true;
  const certificate = socket.getPeerCertificate(true);
  if (!certificate.raw) return true;
  const error = certificateError(certificate, restrictions) ?? (path ? revocationError(certificate, path) : undefined);
  if (!error) return true;
  onRejected?.(error);
  socket.destroy();
  return false;
}

export function checkPeerIdentity(path?: string, restrictions?: CertificateRestrictions): typeof checkServerIdentity {
  return (host, certificate) => {
    const error = checkServerIdentity(host, certificate);
    if (error) return error;
    const names = certificate.subjectaltname ?? "";
    if (!isIP(host) && !/(?:^|, )DNS:/.test(names)) return new Error("Peer certificate has no DNS subject alternative name");
    return certificateError(certificate, restrictions) ?? (path ? revocationError(certificate, path) : undefined);
  };
}
