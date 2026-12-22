import { X509Certificate } from "node:crypto";

interface DerValue { tag: number; start: number; end: number }
interface Extension { critical: boolean; value: Buffer }

function der(bytes: Buffer, offset: number, limit: number): DerValue {
  if (offset + 2 > limit) throw new Error("Invalid certificate");
  const tag = bytes[offset++]!, first = bytes[offset++]!;
  let size = first;
  if (first & 0x80) {
    const count = first & 0x7f;
    if (!count || count > 4 || offset + count > limit) throw new Error("Invalid certificate");
    size = 0;
    for (let i = 0; i < count; i++) size = size * 256 + bytes[offset++]!;
  }
  if (offset + size > limit) throw new Error("Invalid certificate");
  return { tag, start: offset, end: offset + size };
}

function children(bytes: Buffer, value: DerValue): DerValue[] {
  const result: DerValue[] = [];
  for (let offset = value.start; offset < value.end;) {
    const child = der(bytes, offset, value.end);
    result.push(child);
    offset = child.end;
  }
  return result;
}

function extensions(bytes: Buffer): Map<string, Extension> {
  const root = der(bytes, 0, bytes.length);
  const certificate = children(bytes, root);
  if (root.tag !== 0x30 || root.end !== bytes.length || certificate.length !== 3 ||
    certificate[0]?.tag !== 0x30 || certificate[1]?.tag !== 0x30 || certificate[2]?.tag !== 0x03) throw new Error("Invalid certificate");
  const tbs = children(bytes, certificate[0]), signature = tbs[tbs[0]?.tag === 0xa0 ? 2 : 1];
  const algorithm = certificate[1];
  if (signature?.tag !== 0x30 || !bytes.subarray(signature.start, signature.end).equals(bytes.subarray(algorithm.start, algorithm.end))) {
    throw new Error("Invalid certificate signature");
  }
  const field = children(bytes, certificate[0]).find((item) => item.tag === 0xa3);
  const result = new Map<string, Extension>();
  if (!field) return result;
  const list = children(bytes, field);
  if (list.length !== 1 || list[0]?.tag !== 0x30) throw new Error("Invalid certificate extensions");
  for (const item of children(bytes, list[0])) {
    const parts = children(bytes, item), oid = parts[0];
    if (item.tag !== 0x30 || oid?.tag !== 0x06 || parts.length < 2 || parts.length > 3) throw new Error("Invalid certificate extension");
    const name = bytes.subarray(oid.start, oid.end).toString("hex");
    const critical = parts.length === 3;
    if (result.has(name) || critical && (parts[1]?.tag !== 0x01 || parts[1].end - parts[1].start !== 1)) {
      throw new Error("Invalid certificate extension");
    }
    const value = parts.at(-1)!;
    if (value.tag !== 0x04) throw new Error("Invalid certificate extension");
    result.set(name, { critical: critical && bytes[parts[1]!.start] !== 0, value: bytes.subarray(value.start, value.end) });
  }
  return result;
}

function usable(certificate: X509Certificate, purpose: "server" | "client", authority: boolean): boolean {
  const now = Date.now();
  if (!(Date.parse(certificate.validFrom) <= now && now <= Date.parse(certificate.validTo))) return false;
  if (certificate.ca !== authority) return false;
  const key = certificate.publicKey, type = key.asymmetricKeyType, details = key.asymmetricKeyDetails;
  if (type === "rsa" || type === "rsa-pss") { if ((details?.modulusLength ?? 0) < 2048) return false; }
  else if (type === "ec") { if (!["prime256v1", "secp384r1", "secp521r1"].includes(details?.namedCurve ?? "")) return false; }
  else if (type !== "ed25519" && type !== "ed448") return false;
  const usage = certificate.keyUsage;
  const expected = purpose === "server" ? "1.3.6.1.5.5.7.3.1" : "1.3.6.1.5.5.7.3.2";
  if (usage && !usage.includes(expected) && !usage.includes("2.5.29.37.0")) return false;
  const supported = new Set(["551d0e", "551d0f", "551d11", "551d13", "551d23", "551d25"]);
  const constraints = new Set(["551d1e", "551d21", "551d24", "551d36"]);
  let basicConstraints = false;
  for (const [oid, extension] of extensions(certificate.raw)) {
    if (constraints.has(oid) || extension.critical && !supported.has(oid)) return false;
    if (oid === "551d13") {
      const sequence = der(extension.value, 0, extension.value.length), fields = children(extension.value, sequence);
      if (sequence.tag !== 0x30 || sequence.end !== extension.value.length || fields.length > 2) return false;
      const ca = fields[0]?.tag === 0x01 && fields[0].end - fields[0].start === 1 && extension.value[fields[0].start] === 0xff;
      if (ca !== authority || fields.length && fields[0]?.tag !== 0x01 || fields[1] && (!ca || fields[1].tag !== 0x02)) return false;
      basicConstraints = true;
    }
    if (oid === "551d0f") {
      const bits = der(extension.value, 0, extension.value.length);
      if (bits.tag !== 0x03 || bits.end !== extension.value.length || bits.end - bits.start < 2 || extension.value[bits.start]! > 7) return false;
      const flags = extension.value[bits.start + 1]!;
      if (authority ? !(flags & 0x04) : !(flags & (purpose === "server" ? 0xa0 : 0x80))) return false;
    }
    if (oid === "551d25" && !usage?.length) return false;
    if (oid === "551d11") {
      const names = der(extension.value, 0, extension.value.length);
      if (names.tag !== 0x30 || names.end !== extension.value.length ||
        children(extension.value, names).some((name) => ![0x81, 0x82, 0x86, 0x87].includes(name.tag) ||
          name.end === name.start || name.tag === 0x87 && ![4, 16].includes(name.end - name.start))) return false;
    }
  }
  return !authority || basicConstraints;
}

// OpenSSL can classify a self-issued certificate as self-signed before looking for its issuer.
export function verifySelfIssuedCertificate(raw: Buffer | undefined, trusted: string | Buffer | readonly (string | Buffer)[] | undefined,
  purpose: "server" | "client"): boolean {
  if (!raw || !trusted) return false;
  try {
    const certificate = new X509Certificate(raw);
    if (certificate.subject !== certificate.issuer || !usable(certificate, purpose, false)) return false;
    const outer = der(raw, 0, raw.length), algorithm = children(raw, outer)[1]!;
    const oid = children(raw, algorithm)[0];
    if (oid?.tag !== 0x06 || !["2a864886f70d01010b", "2a864886f70d01010c", "2a864886f70d01010d",
      "2a8648ce3d040302", "2a8648ce3d040303", "2a8648ce3d040304", "2b6570", "2b6571"].includes(raw.subarray(oid.start, oid.end).toString("hex"))) return false;
    for (const bundle of Array.isArray(trusted) ? trusted : [trusted]) {
      const pem = bundle.toString();
      for (const match of pem.matchAll(/-----BEGIN CERTIFICATE-----[\s\S]*?-----END CERTIFICATE-----/g)) {
        const issuer = new X509Certificate(match[0]);
        if (usable(issuer, purpose, true) && certificate.checkIssued(issuer) && certificate.verify(issuer.publicKey)) return true;
      }
    }
  } catch { return false; }
  return false;
}
