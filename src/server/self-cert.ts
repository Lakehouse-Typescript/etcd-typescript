import { generateKeyPairSync, randomBytes, sign } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { isIP } from "node:net";
import { join } from "node:path";
import { EtcdServerError } from "../core/errors.js";

function der(tag: number, value: Buffer): Buffer {
  const length: number[] = [];
  for (let n = value.length; n > 0; n = Math.floor(n / 256)) length.unshift(n & 255);
  return Buffer.concat([Buffer.from([tag, ...(value.length < 128 ? [value.length] : [0x80 | length.length, ...length])]), value]);
}

function sequence(...values: Buffer[]): Buffer { return der(0x30, Buffer.concat(values)); }
function integer(value: Buffer): Buffer {
  while (value.length > 1 && value[0] === 0 && !(value[1]! & 0x80)) value = value.subarray(1);
  const bytes = value.length && value[0]! & 0x80 ? Buffer.concat([Buffer.from([0]), value]) : value;
  return der(2, bytes.length ? bytes : Buffer.from([0]));
}

function oid(value: string): Buffer {
  const parts = value.split(".").map(Number), bytes = [parts[0]! * 40 + parts[1]!];
  for (const part of parts.slice(2)) {
    const encoded = [part & 127];
    for (let n = Math.floor(part / 128); n > 0; n = Math.floor(n / 128)) encoded.unshift((n & 127) | 128);
    bytes.push(...encoded);
  }
  return der(6, Buffer.from(bytes));
}

function time(date: Date): Buffer {
  const value = date.toISOString().replace(/[-:T]/g, "").replace(/\.\d{3}Z$/, "Z");
  const year = date.getUTCFullYear();
  return year >= 1950 && year < 2050 ? der(0x17, Buffer.from(value.slice(2))) : der(0x18, Buffer.from(value));
}

function ipBytes(host: string): Buffer {
  if (isIP(host) === 4) return Buffer.from(host.split(".").map(Number));
  const [left = "", right] = host.split("::");
  const before = left ? left.split(":") : [], after = right ? right.split(":") : [];
  const words = right === undefined ? before : [...before, ...Array(8 - before.length - after.length).fill("0"), ...after];
  const result = Buffer.alloc(16);
  words.forEach((word, index) => result.writeUInt16BE(parseInt(word, 16), index * 2));
  return result;
}

function pem(label: string, bytes: Buffer): Buffer {
  const lines = bytes.toString("base64").match(/.{1,64}/g) ?? [];
  return Buffer.from(`-----BEGIN ${label}-----\n${lines.join("\n")}\n-----END ${label}-----\n`);
}

export function selfSignedTls(dataDir: string, side: "client" | "peer", urls: readonly string[], years = 1): { cert: Buffer; key: Buffer } {
  if (!Number.isSafeInteger(years) || years < 1) throw new EtcdServerError("INVALID_OPTIONS", "Invalid certificate validity");
  const directory = join(dataDir, "fixtures", side), certPath = join(directory, "cert.pem"), keyPath = join(directory, "key.pem");
  if (existsSync(certPath) && existsSync(keyPath)) return { cert: readFileSync(certPath), key: readFileSync(keyPath) };
  const hosts = [...new Set(urls.map((url) => new URL(url).hostname.replace(/^\[|\]$/g, "") || "localhost"))];
  const { privateKey, publicKey } = generateKeyPairSync("ec", { namedCurve: "secp521r1" });
  const algorithm = sequence(oid("1.2.840.10045.4.3.2"));
  const subject = sequence(der(0x31, sequence(oid("2.5.4.10"), der(0x0c, Buffer.from("etcd")))));
  const extension = (id: string, value: Buffer, critical = false): Buffer => sequence(oid(id),
    ...(critical ? [der(1, Buffer.from([255]))] : []), der(4, value));
  const names = hosts.map((host) => isIP(host) ? der(0x87, ipBytes(host)) : der(0x82, Buffer.from(host)));
  const extensions = sequence(
    extension("2.5.29.19", sequence(der(1, Buffer.from([255]))), true),
    extension("2.5.29.15", der(3, Buffer.from([1, 0xa2])), true),
    extension("2.5.29.37", sequence(oid("1.3.6.1.5.5.7.3.1"))),
    extension("2.5.29.17", sequence(...names)),
  );
  const now = new Date(), expires = new Date(now.getTime() + years * 365 * 24 * 60 * 60 * 1000);
  if (!Number.isFinite(expires.getTime()) || expires.getUTCFullYear() > 9999) throw new EtcdServerError("INVALID_OPTIONS", "Invalid certificate validity");
  const body = sequence(der(0xa0, integer(Buffer.from([2]))), integer(randomBytes(16)), algorithm, subject,
    sequence(time(now), time(expires)), subject, publicKey.export({ type: "spki", format: "der" }), der(0xa3, extensions));
  const signature = sign("sha256", body, privateKey);
  const cert = pem("CERTIFICATE", sequence(body, algorithm, der(3, Buffer.concat([Buffer.from([0]), signature]))));
  const key = Buffer.from(privateKey.export({ type: "sec1", format: "pem" }));
  mkdirSync(directory, { recursive: true, mode: 0o700 });
  const suffix = "." + randomBytes(8).toString("hex");
  writeFileSync(keyPath + suffix, key, { mode: 0o600, flag: "wx" });
  writeFileSync(certPath + suffix, cert, { mode: 0o644, flag: "wx" });
  renameSync(keyPath + suffix, keyPath);
  renameSync(certPath + suffix, certPath);
  return { cert, key };
}
