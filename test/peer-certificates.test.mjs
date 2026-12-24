import assert from "node:assert/strict";
import { execFile, spawnSync } from "node:child_process";
import { X509Certificate } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import * as https from "node:https";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { Readable } from "node:stream";
import { verifySelfIssuedCertificate } from "../dist/core/certificates.js";
import { checkPeerIdentity } from "../dist/core/revocation.js";
import { PeerHttpsAgent } from "../dist/raft/peer-tls.js";
import { readPeerFrames, writePeer } from "../dist/raft/peer-io.js";
import { createEtcdServer } from "../dist/server/index.js";
import { ports, url } from "./support.mjs";

const execute = promisify(execFile);
const opensslAvailable = spawnSync("openssl", ["version"]).status === 0;

test("Raft stream frames handle split headers, messages, and invalid lengths", async () => {
  const frame = (value) => {
    const data = Buffer.from(value), header = Buffer.alloc(8);
    header.writeBigUInt64BE(BigInt(data.length));
    return Buffer.concat([header, data]);
  };
  const bytes = Buffer.concat([frame("first"), frame("second")]);
  const received = [];
  await readPeerFrames(Readable.from([...bytes].map((byte) => Buffer.from([byte]))), (data) => received.push(data.toString()));
  assert.deepEqual(received, ["first", "second"]);
  await assert.rejects(readPeerFrames(Readable.from([bytes.subarray(0, -1)]), () => {}), /Incomplete/);
  const oversized = Buffer.alloc(8);
  oversized.writeBigUInt64BE(512n * 1024n * 1024n + 1n);
  await assert.rejects(readPeerFrames(Readable.from([oversized]), () => {}), /Invalid/);
});

test("peer TLS verifies self-issued names against their actual issuer", { skip: !opensslAvailable, timeout: 30000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-peer-issuer-"));
  const file = (name) => join(directory, name);
  const run = (...args) => execute("openssl", args, { cwd: directory });
  const subject = "/O=etcd/OU=etcd Security";
  let server, agent;
  try {
    for (const name of ["ca", "other-ca", "restricted-ca"]) {
      await run("req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-days", "1",
        "-keyout", name + ".key", "-out", name + ".crt", "-subj", subject,
        "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign,cRLSign",
        ...(name === "restricted-ca" ? ["-addext", "nameConstraints=critical,permitted;DNS:.example.com"] : []));
    }
    await run("req", "-new", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
      "-keyout", "leaf.key", "-out", "leaf.csr", "-subj", subject);
    await run("req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-days", "1",
      "-keyout", "cn.key", "-out", "cn.crt", "-subj", "/CN=localhost");
    const commonNameOnly = new X509Certificate(await readFile(file("cn.crt"))).toLegacyObject();
    assert.ok(checkPeerIdentity()("localhost", commonNameOnly) instanceof Error);
    await writeFile(file("leaf.ext"), "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n" +
      "extendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=IP:127.0.0.1,DNS:localhost\nauthorityKeyIdentifier=none\n");
    await writeFile(file("server.ext"), "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n" +
      "extendedKeyUsage=serverAuth\nsubjectAltName=IP:127.0.0.1,DNS:localhost\nauthorityKeyIdentifier=none\n");
    await writeFile(file("unknown.ext"), "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n" +
      "extendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=IP:127.0.0.1\nauthorityKeyIdentifier=none\n1.2.3.4=critical,DER:05:00\n");
    for (const [name, ca, ext, serial] of [["leaf", "ca", "leaf.ext", "2"], ["forged", "other-ca", "leaf.ext", "3"],
      ["server-only", "ca", "server.ext", "4"], ["restricted", "restricted-ca", "leaf.ext", "5"], ["unknown", "ca", "unknown.ext", "6"]]) {
      await run("x509", "-req", "-in", "leaf.csr", "-CA", ca + ".crt", "-CAkey", ca + ".key", "-set_serial", serial,
        "-days", "1", "-extfile", ext, "-out", name + ".crt");
    }
    const [ca, otherCa, cert, key, forged, serverOnly, restrictedCa, restricted, unknown] = await Promise.all(
      ["ca.crt", "other-ca.crt", "leaf.crt", "leaf.key", "forged.crt", "server-only.crt", "restricted-ca.crt", "restricted.crt",
        "unknown.crt"].map((name) => readFile(file(name))));
    const raw = (certificate) => new X509Certificate(certificate).raw;
    assert.equal(verifySelfIssuedCertificate(raw(cert), ca, "server"), true);
    assert.equal(verifySelfIssuedCertificate(raw(cert), ca, "client"), true);
    assert.equal(verifySelfIssuedCertificate(raw(cert), otherCa, "server"), false);
    assert.equal(verifySelfIssuedCertificate(raw(forged), ca, "client"), false);
    assert.equal(verifySelfIssuedCertificate(raw(serverOnly), ca, "client"), false);
    assert.equal(verifySelfIssuedCertificate(raw(restricted), restrictedCa, "server"), false);
    assert.equal(verifySelfIssuedCertificate(raw(unknown), ca, "server"), false);
    const now = Date.now;
    try { Date.now = () => now() + 2 * 86400 * 1000; assert.equal(verifySelfIssuedCertificate(raw(cert), ca, "server"), false); }
    finally { Date.now = now; }
    const [clientPort, peerPort] = await ports(2), endpoint = "https://127.0.0.1:" + peerPort;
    server = createEtcdServer({ dataDir: file("data"), listenClientUrls: [url(clientPort)], listenPeerUrl: endpoint,
      peerTls: { ca, cert, key, clientCertAuth: true } });
    await server.start(); await server.waitForReady();
    agent = new PeerHttpsAgent({ keepAlive: false });
    const request = (clientCert, hostname = "localhost") => new Promise((resolve, reject) => {
      https.get(endpoint + "/version", { agent, ca, cert: clientCert, key, servername: hostname }, (response) => {
        response.resume(); response.once("end", () => resolve(response.statusCode));
      }).once("error", reject);
    });
    assert.equal(await request(cert), 200);
    await assert.rejects(request(forged));
    await assert.rejects(request(serverOnly));
    await assert.rejects(request(cert, "other.example"));
  } finally { agent?.destroy(); await server?.close(); await rm(directory, { recursive: true, force: true }); }
});

test("pending Raft writes share one close listener and detach after completion", async () => {
  const stream = new Readable({ read() {} });
  const callbacks = [];
  stream.write = (_, done) => { callbacks.push(done); return false; };
  const send = () => writePeer(stream, Buffer.from("test"), 5000);
  const writes = Array.from({ length: 32 }, send);
  assert.equal(stream.listenerCount("close"), 1);
  callbacks.shift()();
  await writes.shift();
  assert.equal(stream.listenerCount("close"), 1);
  stream.destroy();
  const results = await Promise.allSettled(writes);
  assert.ok(results.every((result) => result.status === "rejected" && /stream closed/.test(result.reason.message)));
  for (const done of callbacks) done();
  assert.equal(stream.listenerCount("close"), 0);
  await assert.rejects(send(), /stream closed/);
});

test("Raft write cleanup covers synchronous completion, throws and timeout", async () => {
  const stream = new Readable({ read() {} });
  const send = () => writePeer(stream, Buffer.alloc(1), 5);
  stream.write = (_, done) => { done(); return true; };
  await send();
  assert.equal(stream.listenerCount("close"), 0);
  stream.write = () => { throw new Error("write failed"); };
  await assert.rejects(send(), /write failed/);
  assert.equal(stream.listenerCount("close"), 0);
  stream.write = () => false;
  const keepAlive = setTimeout(() => {}, 1000);
  try { await assert.rejects(send(), /timed out/); } finally { clearTimeout(keepAlive); }
  assert.equal(stream.listenerCount("close"), 0);
  assert.ok(stream.destroyed);
});
