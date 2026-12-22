import assert from "node:assert/strict";
import { execFile, spawn, spawnSync } from "node:child_process";
import { createPrivateKey, X509Certificate } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import * as https from "node:https";
import * as http2 from "node:http2";
import { createConnection } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import { EtcdClient } from "../dist/index.js";
import { createEtcdServer, createJoiningEtcdServer } from "../dist/server/index.js";
import { selfSignedTls } from "../dist/server/self-cert.js";
import { checkPeerIdentity, revokedSerials, validateCertificateRestrictions } from "../dist/core/revocation.js";
import { ports, retry, url } from "./support.mjs";

const execute = promisify(execFile);
const opensslAvailable = spawnSync("openssl", ["version"]).status === 0;

test("one client address serves plaintext and TLS traffic", { timeout: 30000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-multiplex-tls-"));
  let server, plain, secure;
  try {
    const [clientPort, peerPort] = await ports(2);
    const http = "http://127.0.0.1:" + clientPort, tls = "https://127.0.0.1:" + clientPort;
    const { cert, key } = selfSignedTls(directory, "client", [tls]);
    server = createEtcdServer({ dataDir: directory, listenClientUrls: [http, tls], listenPeerUrl: url(peerPort),
      clientTls: { cert, key } });
    await server.start(); await server.waitForReady();
    plain = new EtcdClient({ endpoints: [http] });
    secure = new EtcdClient({ endpoints: [tls], tls: { rootCertificates: cert } });
    await Promise.all([plain.put("/plain", "http"), secure.put("/secure", "https")]);
    assert.equal((await secure.get("/plain")).toString(), "http");
    assert.equal((await plain.get("/secure")).toString(), "https");
    assert.equal((await fetch(http + "/version")).status, 200);
    const response = await new Promise((resolve, reject) => {
      const request = https.get(tls + "/version", { ca: cert, agent: false }, (res) => {
        res.resume(); res.once("end", () => resolve(res.statusCode));
      });
      request.once("error", reject);
    });
    assert.equal(response, 200);
  } finally { plain?.close(); secure?.close(); await server?.close(); await rm(directory, { recursive: true, force: true }); }
});

test("automatic TLS certificates cover listener addresses and survive restarts", async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-auto-tls-"));
  let server, client;
  try {
    const addresses = ["https://localhost:2379", "https://127.0.0.1:2379", "https://[::1]:2379"];
    const first = selfSignedTls(directory, "client", addresses, 1);
    const cert = new X509Certificate(first.cert);
    assert.ok(cert.checkHost("localhost"));
    assert.ok(cert.checkIP("127.0.0.1"));
    assert.ok(cert.checkIP("::1"));
    assert.ok(cert.verify(cert.publicKey));
    assert.ok(cert.checkPrivateKey(createPrivateKey(first.key)));
    assert.equal((await stat(join(directory, "fixtures", "client", "key.pem"))).mode & 0o777, 0o600);
    assert.deepEqual(selfSignedTls(directory, "client", addresses), first);
    const [clientPort, peerPort] = await ports(2), endpoint = "https://127.0.0.1:" + clientPort;
    server = createEtcdServer({ dataDir: directory, listenClientUrls: [endpoint], listenPeerUrl: url(peerPort), autoTls: true });
    await server.start(); await server.waitForReady();
    client = new EtcdClient({ endpoints: [endpoint], tls: { rootCertificates: first.cert } });
    await client.put("/auto-tls", "ready");
    assert.equal((await client.get("/auto-tls")).toString(), "ready");
    if (process.env.ETCDCTL_REFERENCE_BINARY) {
      await execute(process.env.ETCDCTL_REFERENCE_BINARY, ["--endpoints=" + endpoint,
        "--cacert=" + join(directory, "fixtures", "client", "cert.pem"), "--command-timeout=10s",
        "put", "/auto-tls", "upstream"], { env: { ...process.env, ETCDCTL_API: "3" }, timeout: 15000 });
      assert.equal((await client.get("/auto-tls")).toString(), "upstream");
    }
  } finally {
    client?.close(); await server?.close(); await rm(directory, { recursive: true, force: true });
  }
});

async function certificates(directory) {
  const file = (name) => join(directory, name);
  const run = (...args) => execute("openssl", args, { cwd: directory });
  await run("req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-days", "1",
    "-keyout", "ca.key", "-out", "ca.crt", "-subj", "/CN=Local test CA");
  for (const [name, cn, usage] of [["server", "localhost", "serverAuth"], ["client", "root", "clientAuth"], ["unnamed", "", "clientAuth"]]) {
    await writeFile(file(name + ".ext"), `subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=${usage}\n`);
    await run("req", "-new", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
      "-keyout", name + ".key", "-out", name + ".csr", "-subj", cn ? "/CN=" + cn : "/O=Local test");
    await run("x509", "-req", "-in", name + ".csr", "-CA", "ca.crt", "-CAkey", "ca.key", "-CAcreateserial",
      "-days", "1", "-out", name + ".crt", "-extfile", name + ".ext");
  }
  const [ca, cert, key, serverCert, serverKey, unnamedCert, unnamedKey] = await Promise.all([
    "ca.crt", "client.crt", "client.key", "server.crt", "server.key", "unnamed.crt", "unnamed.key",
  ].map((name) => readFile(file(name))));
  return { ca, cert, key, serverCert, serverKey, unnamedCert, unnamedKey };
}

test("peer TLS accepts an allowed client certificate and rejects other names", { skip: !opensslAvailable, timeout: 30000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-peer-tls-"));
  let server;
  const events = [];
  try {
    const { ca, cert, key, serverCert, serverKey, unnamedCert, unnamedKey } = await certificates(directory);
    const [clientPort, peerPort] = await ports(2), endpoint = "https://127.0.0.1:" + peerPort;
    server = createEtcdServer({ dataDir: join(directory, "data"), listenClientUrls: [url(clientPort)], listenPeerUrl: endpoint,
      peerTls: { ca, cert: serverCert, key: serverKey, clientCertAuth: true, allowedCommonNames: ["root"],
        skipClientSanVerification: true }, log: (event, fields) => events.push({ event, fields }) });
    await server.start();
    await server.waitForReady();
    const request = (clientCert, clientKey) => new Promise((resolve, reject) => {
      const req = https.get(endpoint + "/version", { ca, cert: clientCert, key: clientKey, servername: "localhost", agent: false }, (res) => {
        res.resume(); res.once("end", () => resolve(res.statusCode));
      });
      req.once("error", reject);
    });
    assert.equal(await request(cert, key), 200);
    await assert.rejects(request(unnamedCert, unnamedKey));
    assert.ok(events.some(({ event, fields }) => event === "peer.tls_rejected" && fields.error === "client certificate authentication failed"));
  } finally { await server?.close(); await rm(directory, { recursive: true, force: true }); }
});

test("client certificates authenticate gRPC and the JSON gateway", { skip: !opensslAvailable, timeout: 30000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-tls-test-"));
  let server, client;
  const file = (name) => join(directory, name);
  try {
    const { ca, cert, key, serverCert, serverKey, unnamedCert, unnamedKey } = await certificates(directory);
    const [clientPort, peerPort, gatewayPort] = await ports(3), endpoint = "https://127.0.0.1:" + clientPort;
    const gatewayEndpoint = "https://127.0.0.1:" + gatewayPort;
    const allowedHostnames = ["localhost"];
    server = createEtcdServer({ dataDir: file("data"), listenClientUrls: [endpoint], listenPeerUrl: url(peerPort), listenGatewayUrl: gatewayEndpoint,
      clientTls: { cert: serverCert, key: serverKey, ca, requireClientCertificate: true, allowedHostnames } });
    await server.start();
    await server.waitForReady();
    client = new EtcdClient({ endpoints: [endpoint], tls: { rootCertificates: ca, certificateChain: cert, privateKey: key } });
    await client.auth.addUser("root", "password");
    await client.auth.grantRole("root", "root");
    await client.auth.enable();
    await client.put("/tls", "grpc");
    const gatewayPut = (clientCert, clientKey, token) => new Promise((resolve, reject) => {
      const request = https.request(endpoint + "/v3/kv/put", { method: "POST", ca, cert: clientCert, key: clientKey, agent: false,
        headers: { "content-type": "application/json", ...(token ? { authorization: token } : {}) } }, (res) => {
        let body = "";
        res.setEncoding("utf8");
        res.on("data", (chunk) => { body += chunk; });
        res.on("end", () => resolve({ status: res.statusCode, body }));
      });
      request.on("error", reject);
      request.end(JSON.stringify({ key: Buffer.from("/tls").toString("base64"), value: Buffer.from("http").toString("base64") }));
    });
    assert.equal((await gatewayPut(cert, key)).status, 400);
    const { token } = await client.auth.authenticate("root", "password");
    const response = await gatewayPut(unnamedCert, unnamedKey, token);
    assert.equal(response.status, 200, response.body);
    assert.equal((await client.get("/tls")).toString(), "http");
    const gatewayHttp2 = async (clientCert, clientKey, authorization, target = endpoint) => {
      const session = http2.connect(target, { ca, cert: clientCert, key: clientKey, servername: "localhost" });
      try {
        return await new Promise((resolve, reject) => {
          session.once("error", reject);
          const request = session.request({ ":method": "POST", ":path": "/v3/kv/put", "content-type": "application/json",
            ...(authorization ? { authorization } : {}) });
          let status, body = "";
          request.on("response", (headers) => { status = headers[":status"]; });
          request.setEncoding("utf8");
          request.on("data", (chunk) => { body += chunk; });
          request.once("error", reject);
          request.once("end", () => resolve({ status, body }));
          request.end(JSON.stringify({ key: Buffer.from("/tls").toString("base64"), value: Buffer.from("http2").toString("base64") }));
        });
      } finally { session.destroy(); }
    };
    assert.equal((await gatewayHttp2(cert, key, token)).status, 400);
    const http2Response = await gatewayHttp2(unnamedCert, unnamedKey, token);
    assert.equal(http2Response.status, 200, http2Response.body);
    assert.equal((await client.get("/tls")).toString(), "http2");
    const separateResponse = await gatewayHttp2(unnamedCert, unnamedKey, token, gatewayEndpoint);
    assert.equal(separateResponse.status, 200, separateResponse.body);
    assert.equal((await gatewayHttp2(cert, key, token, gatewayEndpoint)).status, 400);
    await assert.rejects(new Promise((resolve, reject) => {
      https.get(endpoint + "/version", { ca, agent: false }, resolve).on("error", reject);
    }));
    allowedHostnames[0] = "other.example";
    await assert.rejects(new Promise((resolve, reject) => {
      https.get(endpoint + "/version", { ca, cert, key, agent: false }, resolve).on("error", reject);
    }));
  } finally {
    client?.close();
    await server?.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("YAML client certificate common names apply to the listener", { skip: !opensslAvailable, timeout: 30000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-yaml-tls-"));
  const file = (name) => join(directory, name);
  let child, client, log = "";
  try {
    const { ca, cert, key, unnamedCert, unnamedKey } = await certificates(directory);
    const [clientPort, peerPort] = await ports(2), endpoint = "https://127.0.0.1:" + clientPort;
    await writeFile(file("etcd.yml"), `data-dir: ${JSON.stringify(file("data"))}\n` +
      `listen-client-urls: ${endpoint}\nlisten-peer-urls: ${url(peerPort)}\nclient-transport-security:\n` +
      `  cert-file: ${JSON.stringify(file("server.crt"))}\n  key-file: ${JSON.stringify(file("server.key"))}\n` +
      `  trusted-ca-file: ${JSON.stringify(file("ca.crt"))}\n  client-cert-auth: true\n  allowed-cn: [root]\n`);
    child = spawn(process.execPath, ["bin/etcd-ts.js", "--config-file", file("etcd.yml")], { stdio: ["ignore", "ignore", "pipe"] });
    child.stderr.on("data", (chunk) => { log += chunk; });
    client = new EtcdClient({ endpoints: [endpoint], tls: { rootCertificates: ca, certificateChain: cert, privateKey: key },
      timeoutMs: 1500, connectTimeoutMs: 300 });
    await retry(async () => {
      if (child.exitCode !== null) throw new Error(log || "Server exited");
      await client.put("/yaml-tls", "ready");
    }, 15000);
    await assert.rejects(new Promise((resolve, reject) => {
      https.get(endpoint + "/version", { ca, cert: unnamedCert, key: unnamedKey, agent: false }, resolve).on("error", reject);
    }));
  } finally {
    client?.close();
    if (child && child.exitCode === null && child.signalCode === null) {
      const exit = once(child, "exit"); child.kill("SIGTERM");
      const timer = setTimeout(() => child.kill("SIGKILL"), 5000); timer.unref();
      await exit; clearTimeout(timer);
    }
    await rm(directory, { recursive: true, force: true });
  }
});

test("client revocation lists are reloaded for each connection", { skip: !opensslAvailable, timeout: 30000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-crl-test-"));
  const file = (name) => join(directory, name);
  const run = (...args) => execute("openssl", args, { cwd: directory });
  let server;
  try {
    const { ca, cert, key, serverCert, serverKey } = await certificates(directory);
    await Promise.all([writeFile(file("index.txt"), ""), writeFile(file("serial"), "01\n"), writeFile(file("crlnumber"), "01\n")]);
    await writeFile(file("ca.cnf"), `[ca]\ndefault_ca=local\n[local]\ndatabase=index.txt\nnew_certs_dir=.\ncertificate=ca.crt\nprivate_key=ca.key\ndefault_md=sha256\ndefault_crl_days=1\nserial=serial\ncrlnumber=crlnumber\npolicy=policy\n[policy]\ncommonName=supplied\n`);
    const generate = async () => {
      await run("ca", "-gencrl", "-config", "ca.cnf", "-out", "crl.pem", "-batch");
      await run("crl", "-in", "crl.pem", "-outform", "DER", "-out", "crl.der");
    };
    await generate();
    assert.equal(revokedSerials(await readFile(file("crl.der"))).size, 0);
    assert.equal(revokedSerials(await readFile(file("crl.pem"))).size, 0);
    assert.throws(() => revokedSerials(Buffer.from("invalid")));
    const [clientPort, peerPort] = await ports(2), endpoint = "https://127.0.0.1:" + clientPort;
    server = createEtcdServer({ dataDir: file("data"), listenClientUrls: [endpoint], listenPeerUrl: url(peerPort),
      clientTls: { cert: serverCert, key: serverKey, ca, crlFile: file("crl.der") } });
    await server.start(); await server.waitForReady();
    const version = (credentials) => new Promise((resolve, reject) => {
      const request = https.get(endpoint + "/version", { ca, ...credentials, agent: false }, (response) => {
        response.resume(); response.on("end", () => resolve(response.statusCode));
      });
      request.on("error", reject);
    });
    await assert.rejects(version({}));
    assert.equal(await version({ cert, key }), 200);
    await run("ca", "-config", "ca.cnf", "-revoke", "client.crt", "-batch");
    await generate();
    const serial = new X509Certificate(cert).serialNumber.replace(/^0+/, "").toLowerCase();
    assert.ok(revokedSerials(await readFile(file("crl.der"))).has(serial));
    await assert.rejects(version({ cert, key }));
    await writeFile(file("crl.der"), "invalid");
    await assert.rejects(version({ cert, key }));
  } finally { await server?.close(); await rm(directory, { recursive: true, force: true }); }
});

test("separate HTTP listeners share TLS settings with gRPC listeners", { skip: !opensslAvailable, timeout: 30000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-split-tls-"));
  let server, client, certClient, authenticated;
  try {
    const { ca, cert, key, serverCert, serverKey } = await certificates(directory);
    const [grpcPort, securePort, httpPort, peerPort] = await ports(4), endpoint = "https://127.0.0.1:" + httpPort;
    const secureGrpc = "https://127.0.0.1:" + securePort;
    server = createEtcdServer({ dataDir: join(directory, "data"), listenClientUrls: [url(grpcPort), secureGrpc],
      listenClientHttpUrls: [endpoint], listenPeerUrl: url(peerPort), clientTls: { cert: serverCert, key: serverKey, ca } });
    await server.start(); await server.waitForReady();
    client = new EtcdClient({ endpoints: [url(grpcPort)] });
    await client.put("/split", "ready");
    const version = (credentials) => new Promise((resolve, reject) => {
      const request = https.get(endpoint + "/version", { ca, ...credentials, agent: false }, (response) => {
        response.resume(); response.on("end", () => resolve(response.statusCode));
      });
      request.on("error", reject);
    });
    await assert.rejects(version({}));
    assert.equal(await version({ cert, key }), 200);
    await assert.rejects(fetch(url(grpcPort) + "/version"));
    assert.equal((await client.get("/split")).toString(), "ready");
    await client.auth.addUser("root", "password");
    await client.auth.grantRole("root", "root");
    await client.auth.enable();
    certClient = new EtcdClient({ endpoints: [secureGrpc], tls: { rootCertificates: ca, certificateChain: cert, privateKey: key } });
    await assert.rejects(certClient.put("/split", "unauthed"));
    authenticated = new EtcdClient({ endpoints: [secureGrpc], tls: { rootCertificates: ca, certificateChain: cert, privateKey: key },
      username: "root", password: "password" });
    await authenticated.put("/split", "authed");
    assert.equal((await authenticated.get("/split")).toString(), "authed");
  } finally { client?.close(); certClient?.close(); authenticated?.close(); await server?.close(); await rm(directory, { recursive: true, force: true }); }
});

test("peer TLS can use the system trust store without requiring a client certificate", { skip: !opensslAvailable, timeout: 30000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-peer-system-tls-"));
  let server;
  try {
    const { ca, serverCert, serverKey } = await certificates(directory);
    const [clientPort, peerPort] = await ports(2), peer = "https://127.0.0.1:" + peerPort;
    server = createEtcdServer({ dataDir: join(directory, "data"), listenClientUrls: [url(clientPort)],
      listenPeerUrl: peer, peerTls: { cert: serverCert, key: serverKey } });
    await server.start(); await server.waitForReady();
    const status = await new Promise((resolve, reject) => {
      https.get(peer + "/version", { ca, agent: false }, (response) => {
        response.resume(); response.on("end", () => resolve(response.statusCode));
      }).on("error", reject);
    });
    assert.equal(status, 200);
  } finally { await server?.close(); await rm(directory, { recursive: true, force: true }); }
});

test("certificate name restrictions match certificate SANs and common names", { skip: !opensslAvailable, timeout: 30000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-certificate-names-"));
  try {
    const { serverCert } = await certificates(directory);
    const certificate = new X509Certificate(serverCert).toLegacyObject();
    assert.equal(checkPeerIdentity(undefined, { allowedCommonNames: ["localhost"] })("localhost", certificate), undefined);
    assert.equal(checkPeerIdentity(undefined, { allowedCommonNames: ["other", "localhost"] })("localhost", certificate), undefined);
    assert.equal(checkPeerIdentity(undefined, { allowedHostnames: ["127.0.0.1"] })("localhost", certificate), undefined);
    assert.ok(checkPeerIdentity(undefined, { allowedHostnames: ["other.example"] })("localhost", certificate) instanceof Error);
    assert.ok(checkPeerIdentity(undefined, { allowedCommonNames: ["other"] })("localhost", certificate) instanceof Error);
    assert.ok(checkPeerIdentity(undefined, { allowedCommonNames: ["other", "another"] })("localhost", certificate) instanceof Error);
    assert.throws(() => validateCertificateRestrictions({ allowedCommonNames: ["a"], allowedHostnames: ["b"] }));
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("peer certificates match the connecting address unless configured otherwise", { skip: !opensslAvailable, timeout: 30000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-peer-san-"));
  const run = (...args) => execute("openssl", args, { cwd: directory });
  let server;
  try {
    const { ca, serverCert, serverKey } = await certificates(directory);
    await writeFile(join(directory, "alternate.ext"), "subjectAltName=IP:127.0.0.2\nextendedKeyUsage=clientAuth\n");
    await run("req", "-new", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
      "-keyout", "alternate.key", "-out", "alternate.csr", "-subj", "/CN=peer");
    await run("x509", "-req", "-in", "alternate.csr", "-CA", "ca.crt", "-CAkey", "ca.key", "-CAcreateserial",
      "-days", "1", "-out", "alternate.crt", "-extfile", "alternate.ext");
    const [cert, key] = await Promise.all(["alternate.crt", "alternate.key"].map((name) => readFile(join(directory, name))));
    const [clientPort, peerPort] = await ports(2), peer = "https://127.0.0.1:" + peerPort;
    const peerTls = { ca, cert: serverCert, key: serverKey };
    server = createEtcdServer({ dataDir: join(directory, "data"), listenClientUrls: [url(clientPort)], listenPeerUrl: peer, peerTls });
    await server.start(); await server.waitForReady();
    const version = () => new Promise((resolve, reject) => {
      https.get(peer + "/version", { ca, cert, key, agent: false }, (response) => {
        response.resume(); response.on("end", () => resolve(response.statusCode));
      }).on("error", reject);
    });
    await assert.rejects(version());
    peerTls.skipClientSanVerification = true;
    assert.equal(await version(), 200);
  } finally { await server?.close(); await rm(directory, { recursive: true, force: true }); }
});

test("explicit client certificate authentication supports system roots", { skip: !opensslAvailable, timeout: 30000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-client-system-tls-"));
  const file = (name) => join(directory, name);
  let child, client, log = "";
  try {
    const { ca, cert, key } = await certificates(directory);
    const [clientPort, peerPort] = await ports(2), endpoint = "https://127.0.0.1:" + clientPort;
    child = spawn(process.execPath, ["bin/etcd-ts.js", "--data-dir", file("data"), "--listen-client-urls", endpoint,
      "--listen-peer-urls", url(peerPort), "--cert-file", file("server.crt"), "--key-file", file("server.key"),
      "--client-cert-auth", "--bcrypt-cost", "4"], { stdio: ["ignore", "ignore", "pipe"],
      env: { ...process.env, NODE_EXTRA_CA_CERTS: file("ca.crt") } });
    child.stderr.on("data", (chunk) => { log = (log + chunk).slice(-4000); });
    client = new EtcdClient({ endpoints: [endpoint], tls: { rootCertificates: ca, certificateChain: cert, privateKey: key },
      timeoutMs: 1500, connectTimeoutMs: 300 });
    await retry(async () => {
      if (child.exitCode !== null) throw new Error(log || "Server exited");
      await client.put("/system-roots", "ready");
    }, 15000);
    await client.auth.addUser("root", "password"); await client.auth.grantRole("root", "root"); await client.auth.enable();
    await client.put("/system-roots", "authenticated");
    assert.equal((await client.get("/system-roots")).toString(), "authenticated");
  } catch (error) { throw new Error("TLS startup failed: " + log, { cause: error }); }
  finally {
    client?.close();
    if (child && child.exitCode === null && child.signalCode === null) {
      const exit = once(child, "exit"); child.kill("SIGTERM");
      const timer = setTimeout(() => child.kill("SIGKILL"), 5000); timer.unref();
      await exit; clearTimeout(timer);
    }
    await rm(directory, { recursive: true, force: true });
  }
});

test("secure Unix listeners authenticate clients", { skip: !opensslAvailable, timeout: 30000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-unix-tls-"));
  let server, client;
  try {
    const { ca, cert, key, serverCert, serverKey } = await certificates(directory);
    const endpoint = "unixs://" + join(directory, "localhost");
    const [peerPort] = await ports(1);
    server = createEtcdServer({ dataDir: join(directory, "data"), listenClientUrls: [endpoint], listenPeerUrl: url(peerPort),
      clientTls: { cert: serverCert, key: serverKey, ca, requireClientCertificate: true } });
    await server.start(); await server.waitForReady();
    client = new EtcdClient({ endpoints: [endpoint], tls: { rootCertificates: ca, certificateChain: cert, privateKey: key } });
    await client.put("/unix-tls", "secure");
    assert.equal((await client.get("/unix-tls")).toString(), "secure");
    if (process.env.ETCDCTL_REFERENCE_BINARY) {
      await execute(process.env.ETCDCTL_REFERENCE_BINARY, ["--endpoints=" + endpoint, "--cacert=" + join(directory, "ca.crt"),
        "--cert=" + join(directory, "client.crt"), "--key=" + join(directory, "client.key"), "--command-timeout=10s",
        "put", "/unix-tls", "upstream"], { env: { ...process.env, ETCDCTL_API: "3" }, timeout: 15000 });
      assert.equal((await client.get("/unix-tls")).toString(), "upstream");
    }
  } finally {
    client?.close(); await server?.close(); await rm(directory, { recursive: true, force: true });
  }
});

async function peerTlsCluster(withUpstream, auto = false) {
  const directory = await mkdtemp(join(tmpdir(), "etcd-peer-tls-test-"));
  const servers = [], clients = [];
  let child, log = "";
  try {
    const tls = auto ? undefined : await certificates(directory);
    const [a, b, pa, pb] = await ports(4);
    const endpoints = [url(a), url(b)], peers = [pa, pb].map((port) => "https://127.0.0.1:" + port);
    const initialCluster = { a: peers[0], b: peers[1] }, clusterToken = "peer-tls-test";
    const options = (i) => ({ name: i ? "b" : "a", dataDir: join(directory, "data" + i),
      listenClientUrls: [endpoints[i]], listenPeerUrl: peers[i], initialCluster, clusterToken,
      ...(auto ? { peerAutoTls: true } : { peerTls: { ca: tls.ca, cert: tls.serverCert, key: tls.serverKey,
        allowedCommonNames: ["localhost", "root"] },
        peerClientTls: { rootCertificates: tls.ca, certificateChain: tls.cert, privateKey: tls.key } }) });
    servers.push(createEtcdServer(options(0)));
    await servers[0].start();
    if (withUpstream) {
      const file = (name) => join(directory, name);
      child = spawn(process.env.ETCD_REFERENCE_BINARY, ["--name", "b", "--data-dir", join(directory, "data1"),
        "--listen-client-urls", endpoints[1], "--advertise-client-urls", endpoints[1],
        "--listen-peer-urls", peers[1], "--initial-advertise-peer-urls", peers[1],
        "--initial-cluster", `a=${peers[0]},b=${peers[1]}`, "--initial-cluster-token", clusterToken,
        ...(auto ? ["--peer-auto-tls"] : ["--peer-cert-file", file("server.crt"), "--peer-key-file", file("server.key"),
          "--peer-client-cert-file", file("client.crt"), "--peer-client-key-file", file("client.key"),
          "--peer-trusted-ca-file", file("ca.crt")]), "--log-level", "error"],
      { stdio: ["ignore", "ignore", "pipe"], env: Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith("ETCD_"))) });
      child.stderr.on("data", (chunk) => { log = (log + chunk).slice(-16000); });
      child.on("error", (error) => { log += error.message; });
    } else {
      servers.push(createEtcdServer(options(1)));
      await servers[1].start();
    }
    clients.push(...endpoints.map((endpoint) => new EtcdClient({ endpoints: [endpoint], timeoutMs: 5000, connectTimeoutMs: 1000 })));
    await retry(async () => { await Promise.all(clients.map((client) => client.get("/ready"))); }, 20000);
    await retry(() => clients[0].put("/from-a", "a"));
    await retry(() => clients[1].put("/from-b", "b"));
    for (const client of clients) {
      await retry(async () => assert.equal((await client.get("/from-a")).toString(), "a"));
      await retry(async () => assert.equal((await client.get("/from-b")).toString(), "b"));
    }
    const status = await retry(() => Promise.all(clients.map((client) => client.maintenance.status())));
    const leader = status.findIndex((item) => item.header.member_id === item.leader);
    assert.notEqual(leader, -1);
    const target = status[1 - leader].header.member_id;
    await retry(async () => {
      const current = await Promise.all(clients.map((client) => client.maintenance.status()));
      if (current[0].leader === target) return;
      const currentLeader = current.findIndex((item) => item.header.member_id === item.leader);
      assert.notEqual(currentLeader, -1);
      await clients[currentLeader].maintenance.moveLeader(target);
      assert.equal((await clients[0].maintenance.status()).leader, target);
    });
    await retry(() => clients[0].put("/after-transfer", "ok"));
    await retry(async () => assert.equal((await clients[1].get("/after-transfer")).toString(), "ok"));
  } catch (error) { throw new Error("Peer TLS cluster failed: " + log, { cause: error }); }
  finally {
    clients.forEach((client) => client.close());
    await Promise.allSettled(servers.map((server) => server.close()));
    if (child && child.exitCode === null && child.signalCode === null) {
      const exit = new Promise((resolve) => child.once("exit", resolve));
      child.kill("SIGTERM");
      const timer = setTimeout(() => child.kill("SIGKILL"), 5000); timer.unref();
      await exit; clearTimeout(timer);
    }
    await rm(directory, { recursive: true, force: true });
  }
}

test("peer TLS uses separate server and client certificates", { skip: !opensslAvailable, timeout: 45000 }, () => peerTlsCluster(false));
test("peer TLS interoperates with upstream", { skip: !opensslAvailable || !process.env.ETCD_REFERENCE_BINARY, timeout: 60000 }, () => peerTlsCluster(true));
test("automatic peer TLS connects members", { timeout: 45000 }, () => peerTlsCluster(false, true));
test("automatic peer TLS interoperates with upstream", { skip: !process.env.ETCD_REFERENCE_BINARY, timeout: 60000 }, () => peerTlsCluster(true, true));

test("a joining member discovers the cluster with automatic peer TLS", { timeout: 45000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "etcd-join-auto-tls-"));
  const servers = [], clients = [];
  try {
    const [a, b, pa, pb] = await ports(4);
    const endpoints = [url(a), url(b)], peers = [pa, pb].map((port) => "https://localhost:" + port);
    const common = { peerAutoTls: true, clusterToken: "join-auto-tls" };
    servers.push(createEtcdServer({ ...common, name: "a", dataDir: join(directory, "a"),
      listenClientUrls: [endpoints[0]], listenPeerUrl: peers[0] }));
    await servers[0].start(); await servers[0].waitForReady();
    clients.push(...endpoints.map((endpoint) => new EtcdClient({ endpoints: [endpoint], timeoutMs: 1500, connectTimeoutMs: 300 })));
    const { member } = await clients[0].cluster.add([peers[1]], true);
    servers.push(await createJoiningEtcdServer({ ...common, name: "b", dataDir: join(directory, "b"),
      listenClientUrls: [endpoints[1]], listenPeerUrl: peers[1], initialCluster: { a: peers[0], b: peers[1] } }));
    await servers[1].start();
    await retry(() => clients[1].maintenance.status(), 20000);
    await retry(() => clients[0].cluster.promote(member.ID), 20000);
    await retry(() => clients[1].put("/joined", "ready"), 20000);
    assert.equal((await clients[0].get("/joined")).toString(), "ready");
  } finally {
    clients.forEach((client) => client.close());
    await Promise.allSettled(servers.map((server) => server.close()));
    await rm(directory, { recursive: true, force: true });
  }
});

test("shutdown closes connections that are still starting TLS", { timeout: 30000 }, async () => {
  for (const listener of ["etcd peer", "native peer", "gateway"]) {
    const directory = await mkdtemp(join(tmpdir(), "etcd-tls-close-"));
    const [clientPort, peerPort, gatewayPort] = await ports(3);
    const peer = "https://127.0.0.1:" + peerPort;
    const gateway = "https://127.0.0.1:" + gatewayPort;
    const server = createEtcdServer({ dataDir: directory, listenClientUrls: [url(clientPort)],
      listenPeerUrl: listener === "gateway" ? url(peerPort) : peer,
      ...(listener === "gateway" ? { autoTls: true, listenClientHttpUrls: [gateway] } : { peerAutoTls: true }),
      ...(listener === "native peer" ? { peerProtocol: "native" } : {}) });
    let socket, timer;
    try {
      await server.start();
      socket = createConnection({ host: "127.0.0.1", port: listener === "gateway" ? gatewayPort : peerPort });
      socket.on("error", () => {});
      await once(socket, "connect");
      const closed = await Promise.race([
        server.close().then(() => true),
        new Promise((resolve) => { timer = setTimeout(() => resolve(false), 3000); }),
      ]);
      assert.equal(closed, true, listener + " did not close");
    } finally {
      clearTimeout(timer);
      socket?.destroy();
      await server.close();
      await rm(directory, { recursive: true, force: true });
    }
  }
});
