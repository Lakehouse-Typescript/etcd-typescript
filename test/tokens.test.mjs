import assert from "node:assert/strict";
import { generateKeyPairSync, randomBytes } from "node:crypto";
import test from "node:test";
import { compare, hash } from "bcryptjs";
import { AuthStore, passwordHash } from "../dist/core/auth.js";
import { tokenProvider } from "../dist/core/tokens.js";

function authStore() {
  const auth = new AuthStore();
  auth.apply({ kind: "userAdd", name: "root", password: "hash", noPassword: false });
  auth.apply({ kind: "userGrantRole", user: "root", role: "root" });
  auth.apply({ kind: "enable" });
  return auth;
}

function keys(type, options) {
  return generateKeyPairSync(type, {
    ...options, privateKeyEncoding: { type: "pkcs8", format: "pem" },
    publicKeyEncoding: { type: "spki", format: "pem" },
  });
}

test("password hashes interoperate with the portable bcrypt implementation", async () => {
  const password = "päss🔑\0word";
  const encoded = await passwordHash(password, 4);
  assert.ok(await compare(password, encoded));
  const auth = new AuthStore(4);
  auth.apply({ kind: "userAdd", name: "root", password: await hash(password, 4), noPassword: false });
  auth.apply({ kind: "userGrantRole", user: "root", role: "root" });
  auth.apply({ kind: "enable" });
  assert.equal((await auth.authenticate("root", password)).name, "root");
  await assert.rejects(auth.authenticate("root", "wrong"));
  auth.apply({ kind: "userChangePassword", name: "root", password: encoded });
  assert.equal((await auth.authenticate("root", password)).name, "root");
});

test("JWT signing methods validate signatures, expiry and key pairs", () => {
  const auth = authStore();
  const rsa = keys("rsa", { modulusLength: 2048 });
  const ec = [keys("ec", { namedCurve: "prime256v1" }), keys("ec", { namedCurve: "secp384r1" }),
    keys("ec", { namedCurve: "secp521r1" })];
  const ed = keys("ed25519", {});
  const cases = [
    ...["HS256", "HS384", "HS512"].map((method) => [method, { privateKey: randomBytes(32) }]),
    ...["RS256", "RS384", "RS512", "PS256", "PS384", "PS512"].map((method) => [method, rsa]),
    ...["ES256", "ES384", "ES512"].map((method, i) => [method, ec[i]]),
    ["EdDSA", ed],
  ];
  for (const [signMethod, pair] of cases) {
    const options = { type: "jwt", signMethod, ttlMs: 60_000,
      privateKey: Buffer.from(pair.privateKey), ...(pair.publicKey ? { publicKey: Buffer.from(pair.publicKey) } : {}) };
    const provider = tokenProvider(options);
    const token = provider.assign("root", provider.prefix(), 1, auth);
    assert.deepEqual(provider.verify(token, auth.revision), { name: "root", revision: auth.revision }, signMethod);
    const [header, claims, signature] = token.split(".");
    const payload = JSON.parse(Buffer.from(claims, "base64url").toString());
    assert.throws(() => provider.verify(token, auth.revision, payload.exp * 1000), /invalid auth token/);
    const changed = Buffer.from(JSON.stringify({ ...payload, username: "other" })).toString("base64url");
    assert.throws(() => provider.verify(`${header}.${changed}.${signature}`, auth.revision), /invalid auth token/);
    if (pair.publicKey) {
      const verifier = tokenProvider({ type: "jwt", signMethod, publicKey: Buffer.from(pair.publicKey) });
      assert.deepEqual(verifier.verify(token, auth.revision), provider.verify(token, auth.revision));
      assert.throws(() => verifier.assign("root", "", 1, auth), /verify-only/);
    }
  }
  assert.throws(() => tokenProvider({ type: "jwt", signMethod: "RS256",
    privateKey: Buffer.from(rsa.privateKey), publicKey: Buffer.from(keys("rsa", { modulusLength: 2048 }).publicKey) }), /mismatch/);
  assert.throws(() => tokenProvider({ type: "jwt", signMethod: "ES256",
    privateKey: Buffer.from(ec[1].privateKey) }), /curve/);
});

test("empty token mode and simple token lifetimes follow their configured providers", () => {
  const auth = authStore();
  const none = tokenProvider({ type: "none" });
  assert.throws(() => none.assign("root", "", 1, auth), /authentication failed/);
  assert.throws(() => none.verify("anything", auth.revision), /invalid auth token/);
  const simple = tokenProvider({ type: "simple", ttlSeconds: 2 });
  const token = simple.assign("root", simple.prefix(), 1, auth);
  assert.deepEqual(simple.verify(token, auth.revision), { name: "root", revision: auth.revision });
  assert.throws(() => simple.verify(token, auth.revision, Date.now() + 3000), /invalid auth token/);
});
