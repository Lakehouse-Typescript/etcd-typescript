import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { identityFor } from "../dist/server/config.js";
import { Raft } from "../dist/raft/node.js";

test("downgrade waits for compatible versions from every member", async () => {
  const directory = mkdtempSync(join(tmpdir(), "etcd-version-monitor-"));
  const identity = identityFor({ name: "a", initialCluster: {
    a: "http://127.0.0.1:2380", b: "http://127.0.0.1:2382", c: "http://127.0.0.1:2384",
  } });
  let peerVersion = "unavailable";
  const releases = [];
  const transport = { memberVersion: async () => {
    if (peerVersion === "unavailable") throw new Error("Peer unavailable");
    if (peerVersion === "waiting") return new Promise((resolve) => { releases.push(resolve); });
    return peerVersion;
  } };
  const raft = new Raft({ directory, identity, transport });
  const proposals = [];
  try {
    raft.role = "leader";
    raft.state.versions = { cluster: "3.7.0", storage: "3.7.0", downgrade: { enabled: true, targetVersion: "3.6.0" } };
    raft.propose = async (proposal) => { proposals.push(proposal); };
    await raft.checkVersion();
    peerVersion = "3.6.0";
    await raft.checkVersion();
    assert.equal(proposals.length, 0);

    peerVersion = "waiting";
    const checking = raft.checkVersion();
    raft.state.versions.downgrade = { enabled: false, targetVersion: "" };
    for (const release of releases) release("3.7.0");
    await checking;
    assert.equal(proposals.length, 0);

    raft.state.versions.downgrade = { enabled: true, targetVersion: "3.6.0" };
    peerVersion = "3.7.0";
    await raft.checkVersion();
    assert.deepEqual(proposals.map(({ entry }) => entry.command), [{ kind: "clusterVersion", version: "3.6.0" }]);
  } finally { raft.close(); rmSync(directory, { recursive: true, force: true }); }
});
