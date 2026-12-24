import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { EtcdClient, op } from "../dist/index.js";
import { createEtcdServer } from "../dist/server/index.js";
import { ports, retry, url } from "./support.mjs";

for (const peerProtocol of ["etcd", "native"]) {
  test(`lease expiry and transaction limits agree across ${peerProtocol} peers`, { timeout: 45000 }, async () => {
    const directory = await mkdtemp(join(tmpdir(), "etcd-cluster-regression-"));
    const allocated = (await ports(6)).map(url);
    const peers = allocated.slice(0, 3), endpoints = allocated.slice(3);
    const initialCluster = Object.fromEntries(peers.map((peer, i) => ["n" + i, peer]));
    const peerSecret = randomBytes(32);
    const servers = peers.map((peer, i) => createEtcdServer({
      name: "n" + i, dataDir: join(directory, String(i)), listenPeerUrl: peer,
      listenClientUrls: [endpoints[i]], initialCluster, peerSecret, peerProtocol,
      maxTxnOps: i === 1 ? 1 : 128, heartbeatMs: 50, electionMinMs: 500, electionMaxMs: 1000,
    }));
    const clients = endpoints.map((endpoint) => new EtcdClient({ endpoints: [endpoint], timeoutMs: 4000 }));
    let release;
    try {
      await Promise.all(servers.map((server) => server.start()));
      await Promise.all(servers.map((server) => retry(() => server.waitForReady())));
      await clients[0].transaction().then(op.put("/txn/a", "a"), op.put("/txn/b", "b")).commit();
      await assert.rejects(clients[1].transaction().then(op.put("/rejected/a", "a"), op.put("/rejected/b", "b")).commit(),
        (error) => error.status === 3);
      await retry(async () => {
        for (const server of servers) {
          assert.equal(server.raft.state.mvcc.keyCount, 2);
        }
      });
      const leader = servers.find((server) => server.status().role === "leader").raft;
      const propose = leader.propose.bind(leader);
      leader.propose = (value) => {
        if (value.kind !== "command" || value.entry.command.kind !== "leaseExpire") return propose(value);
        release = () => propose(value);
        return Promise.reject(new Error("proposal timed out"));
      };
      const lease = await clients[0].grantLease(2);
      await clients[0].put("/leased", "value", { lease: lease.id });
      await retry(async () => assert.equal(typeof release, "function"), 10000);
      assert.equal(await clients[0].keepAliveOnce(lease.id), "0");
      await release();
      release = undefined;
      assert.equal(leader.expiring.has(lease.id), false);
      await retry(async () => {
        for (const server of servers) {
          assert.equal(server.raft.state.leases.exists(BigInt(lease.id)), false);
          assert.equal(server.raft.state.mvcc.range({ key: Buffer.from("/leased") }).kvs.length, 0);
        }
      });
    } finally {
      if (release) await release().catch(() => {});
      clients.forEach((client) => client.close());
      await Promise.allSettled(servers.map((server) => server.close()));
      await rm(directory, { recursive: true, force: true });
    }
  });
}
