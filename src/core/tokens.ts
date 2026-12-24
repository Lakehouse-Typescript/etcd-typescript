import {
  constants, createHmac, createPrivateKey, createPublicKey, sign, timingSafeEqual, verify,
  type KeyObject, type SignKeyObjectInput,
} from "node:crypto";
import { AuthStore, SimpleTokenStore, type AuthIdentity } from "./auth.js";
import { EtcdError, RpcCode, EtcdServerError } from "./errors.js";

/** The algorithm of signed tokens. */
export type JwtSignMethod = "HS256" | "HS384" | "HS512" | "RS256" | "RS384" | "RS512" |
  "PS256" | "PS384" | "PS512" | "ES256" | "ES384" | "ES512" | "EdDSA";

/** The tokens of signed-in users: `simple` ones that this cluster remembers, or signed `jwt` ones. With `none` nobody can sign in with a password. */
export type AuthTokenOptions =
  | { type: "simple"; ttlSeconds?: number }
  | { type: "none" }
  | { type: "jwt"; signMethod: JwtSignMethod; privateKey?: Buffer; publicKey?: Buffer; ttlMs?: number };

export interface TokenProvider {
  prefix(): string;
  index(token: string): number | undefined;
  assign(name: string, prefix: string, index: number, auth: AuthStore): string;
  verify(token: string, revision: string, now?: number): AuthIdentity;
  invalidateUser(name: string): void;
  clear(): void;
}

const methods = new Set<JwtSignMethod>(["HS256", "HS384", "HS512", "RS256", "RS384", "RS512",
  "PS256", "PS384", "PS512", "ES256", "ES384", "ES512", "EdDSA"]);

function invalidToken(): never {
  throw new EtcdError(RpcCode.Unauthenticated, "etcdserver: invalid auth token");
}

function authFailed(): never {
  throw new EtcdError(RpcCode.InvalidArgument, "etcdserver: authentication failed, invalid user ID or password");
}

class NoTokenProvider implements TokenProvider {
  prefix(): string { return ""; }
  index(): undefined { return undefined; }
  assign(): never { return authFailed(); }
  verify(): never { return invalidToken(); }
  invalidateUser(): void {}
  clear(): void {}
}

class JwtTokenProvider implements TokenProvider {
  private readonly privateKey: KeyObject | undefined;
  private readonly publicKey: KeyObject | undefined;
  private readonly secret: Buffer | undefined;
  private readonly ttl: number;
  private readonly hash: string | null;
  private readonly method: JwtSignMethod;

  constructor(options: Extract<AuthTokenOptions, { type: "jwt" }>) {
    this.method = options.signMethod;
    if (!methods.has(this.method)) throw new EtcdServerError("INVALID_OPTIONS", "auth: invalid auth signature method");
    this.ttl = options.ttlMs ?? 300_000;
    if (!Number.isSafeInteger(this.ttl)) throw new EtcdServerError("INVALID_OPTIONS", "auth: invalid token lifetime");
    this.hash = this.method === "EdDSA" ? null : "sha" + this.method.slice(2);
    if (this.method.startsWith("HS")) {
      if (!options.privateKey?.length) throw new EtcdServerError("INVALID_OPTIONS", "auth: missing key data");
      this.secret = Buffer.from(options.privateKey);
      return;
    }
    this.privateKey = options.privateKey?.length ? createPrivateKey(options.privateKey) : undefined;
    this.publicKey = options.publicKey?.length ? createPublicKey(options.publicKey) :
      this.privateKey ? createPublicKey(this.privateKey) : undefined;
    if (!this.publicKey) throw new EtcdServerError("INVALID_OPTIONS", "auth: missing key data");
    const expected = this.method === "EdDSA" ? "ed25519" : this.method.startsWith("ES") ? "ec" : "rsa";
    if (this.publicKey.asymmetricKeyType !== expected || this.privateKey && this.privateKey.asymmetricKeyType !== expected) {
      throw new EtcdServerError("INVALID_OPTIONS", "auth: invalid key type");
    }
    if (this.privateKey && !createPublicKey(this.privateKey).export({ type: "spki", format: "der" })
      .equals(this.publicKey.export({ type: "spki", format: "der" }))) throw new EtcdServerError("INVALID_OPTIONS", "auth: key mismatch");
    if (expected === "ec") {
      const curve = { ES256: "prime256v1", ES384: "secp384r1", ES512: "secp521r1" }[this.method as "ES256" | "ES384" | "ES512"];
      if (this.publicKey.asymmetricKeyDetails?.namedCurve !== curve) throw new EtcdServerError("INVALID_OPTIONS", "auth: invalid key curve");
    }
  }

  prefix(): string { return ""; }
  index(): undefined { return undefined; }
  invalidateUser(): void {}
  clear(): void {}

  private keyOptions(key: KeyObject, signing: boolean): SignKeyObjectInput {
    if (this.method.startsWith("PS")) return { key, padding: constants.RSA_PKCS1_PSS_PADDING,
      saltLength: signing ? constants.RSA_PSS_SALTLEN_DIGEST : constants.RSA_PSS_SALTLEN_AUTO };
    if (this.method.startsWith("ES")) return { key, dsaEncoding: "ieee-p1363" };
    return { key };
  }

  assign(name: string, _prefix: string, _index: number, auth: AuthStore): string {
    if (!auth.canIssueToken(name)) return authFailed();
    if (!this.secret && !this.privateKey) throw new EtcdError(RpcCode.Unknown, "auth: token signing attempted with verify-only key");
    const header = Buffer.from(JSON.stringify({ alg: this.method, typ: "JWT" })).toString("base64url");
    const claims = `{"exp":${Math.floor((Date.now() + this.ttl) / 1000)},"revision":${auth.revision},"username":${JSON.stringify(name)}}`;
    const payload = Buffer.from(claims).toString("base64url"), data = Buffer.from(`${header}.${payload}`);
    const signature = this.secret ? createHmac(this.hash!, this.secret).update(data).digest()
      : sign(this.hash, data, this.keyOptions(this.privateKey!, true));
    return `${data.toString()}.${signature.toString("base64url")}`;
  }

  verify(token: string, _revision: string, now = Date.now()): AuthIdentity {
    try {
      const parts = token.split(".");
      if (parts.length !== 3 || parts.some((part) => !/^[A-Za-z0-9_-]+$/.test(part) ||
        Buffer.from(part, "base64url").toString("base64url") !== part)) return invalidToken();
      const [header, payload, signature] = parts as [string, string, string];
      const metadata = JSON.parse(Buffer.from(header, "base64url").toString()) as { alg?: string };
      if (metadata.alg !== this.method) return invalidToken();
      const data = Buffer.from(`${header}.${payload}`), supplied = Buffer.from(signature, "base64url");
      const expected = this.secret ? createHmac(this.hash!, this.secret).update(data).digest() : undefined;
      const valid = expected ? supplied.length === expected.length && timingSafeEqual(supplied, expected)
        : verify(this.hash, data, this.keyOptions(this.publicKey!, false), supplied);
      if (!valid) return invalidToken();
      const claims = JSON.parse(Buffer.from(payload, "base64url").toString()) as Record<string, unknown>;
      const seconds = now / 1000;
      if (typeof claims.username !== "string" || typeof claims.revision !== "number" || !Number.isFinite(claims.revision) ||
        claims.revision < 0 || claims.revision >= 2 ** 64 ||
        claims.exp !== undefined && (typeof claims.exp !== "number" || seconds >= claims.exp) ||
        claims.nbf !== undefined && (typeof claims.nbf !== "number" || seconds < claims.nbf)) return invalidToken();
      return { name: claims.username, revision: BigInt(Math.trunc(claims.revision)).toString() };
    } catch { return invalidToken(); }
  }
}

export function tokenProvider(options: AuthTokenOptions = { type: "simple" }): TokenProvider {
  if (options.type === "none") return new NoTokenProvider();
  if (options.type === "jwt") return new JwtTokenProvider(options);
  const ttl = options.ttlSeconds ?? 300;
  if (!Number.isSafeInteger(ttl) || ttl < 0 || !Number.isSafeInteger(ttl * 1000)) throw new EtcdServerError("INVALID_OPTIONS", "auth: invalid token lifetime");
  return new SimpleTokenStore(ttl * 1000);
}
