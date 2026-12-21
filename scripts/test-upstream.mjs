import { spawn } from "node:child_process";
import { access, mkdtemp, realpath, rm, symlink } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const source = process.env.ETCD_UPSTREAM_SOURCE;
const ctl = process.env.ETCDCTL_REFERENCE_BINARY;
const utl = process.env.ETCDUTL_REFERENCE_BINARY;
const lastRelease = process.env.ETCD_LAST_RELEASE_BINARY;
const suite = process.argv[2] ?? "api";
if (!["api", "cluster", "recovery", "operations", "upgrade"].includes(suite)) {
  process.stderr.write("Select the api, cluster, recovery, operations, or upgrade suite\n");
  process.exit(1);
}
if (!source || !ctl || !utl) {
  process.stderr.write("Set ETCD_UPSTREAM_SOURCE, ETCDCTL_REFERENCE_BINARY and ETCDUTL_REFERENCE_BINARY\n");
  process.exit(1);
}
if (suite === "upgrade" && !lastRelease) {
  process.stderr.write("Set ETCD_LAST_RELEASE_BINARY to the previous minor release server\n");
  process.exit(1);
}
await access(join(resolve(source), "tests", "e2e"));
const directory = await mkdtemp(join(tmpdir(), "etcd-release-tests-"));
let shortDirectory;
if (process.platform !== "win32" && Buffer.byteLength(directory) > 30) {
  try {
    shortDirectory = await mkdtemp("/tmp/e-");
    await symlink(resolve(directory), join(shortDirectory, "t"));
  } catch {
    if (shortDirectory) await rm(shortDirectory, { recursive: true, force: true });
    shortDirectory = undefined;
  }
}
const wrapper = fileURLToPath(new URL("./upstream-server.mjs", import.meta.url));
const cases = "^(" + [
  "TestCtlV3(Watch|WatchNoTLS|WatchClientTLS|WatchPeerTLS|PutIgnoreValue|PutIgnoreLease|GetFormat|GetRev|GetMinMaxCreateModRev|GetKeysOnly|GetCountOnly|GetRevokedCRL|GetRevokedCRLGRPCOnly|LeaseKeepAlive|LeaseKeepAliveNoTLS|LeaseKeepAliveDisableFastKeepAlive|Lock|LockWithCmd|Elect|MemberList|MemberListWithHex|MemberUpdate|MemberUpdateNoTLS|AuthAndWatch|AuthAndWatchJWT|AuthFromKeyPerm|AuthSnapshot|AuthSnapshotJWT|AuthCertCN|AuthCertCNAndUsername|AuthCertCNAndUsernameNoPassword|GetAuthStatus|Snapshot|Version|SerializableRead|LinearizableRead|MakeMirror|MakeMirrorModifyDestPrefix|MakeMirrorNoDestPrefix|MakeMirrorWithWatchRev)",
  "TestCurlV3(Auth.*|ClusterOperations|ElectionLeader|LeaseGrantNoTLS|LeaseKeepAliveNoTLS|LeaseLeasesNoTLS|LeaseRevokeNoTLS|LockOperations|CampaignNoTLS|ProclaimMissiongLeaderKeyNoTLS|ResignMissiongLeaderKeyNoTLS|Maintenance.*|Watch|KVBasicOperation|KVTxn|KVCompact)",
  "Test(V3Metrics(Secure|Insecure)|HTTPLivezReadyzHandler|CtlV3DefragOffline|CtlV3WatchTimeout|DeleteEventDrop_Issue18089)",
].join("|") + ")$";
const suites = {
  api: cases,
  cluster: "^Test(RuntimeReconfig(GrowClusterSize|DecreaseClusterSize|RollingUpgrade)|" +
    "CtlV3(MemberAdd|MemberAddAsLearner|MemberAddAsLearnerWithOneMemberDown|MemberPromoteWithAuthFromLeader|" +
    "MemberPromoteWithAuthFromFollower|MemberUpdateClientTLS|MemberUpdatePeerTLS|ConsistentMemberList|MoveLeaderScenarios|" +
    "SnapshotCorrupt|SnapshotStatusBeforeRestore|SnapshotVersion)|Etcd(MultiPeer|UnixPeers|AdvertiseClientUnix|TLSVersion)|" +
    "ConnectionMultiplexing|ClusterVersion|TxnRangeConsistency|GracefulShutdown|V3LearnerMetricRecover|V3LearnerMetricApplyFromSnapshotTest)$",
  recovery: "^Test(ForceNewCluster|ForceNewCluster_MemberCount|ForceNewCluster_AddLearner_MemberCount|" +
    "RestoreCompactionRevBump|StartWatcherFromCompactedRevision)$",
  operations: "^Test(EtcdExampleConfig|EtcdListenMetricsURLsWithMissingClientTLSInfo|" +
    "EtcdPeerNameAuth|EtcdPeerLocalAddr|BootstrapDefragFlag|SnapshotCatchupEntriesFlag|" +
    "EtcdDeprecatedFlags|V2DeprecationEnforceDefaultValue|V2DeprecationNotYet|ServerJsonLogging|" +
    "NoErrorLogsDuringNormalOperations|WarningApplyDuration)$",
  upgrade: "^Test(DowngradeUpgradeClusterOf1|DowngradeUpgrade2InClusterOf3|DowngradeUpgradeClusterOf3|" +
    "DowngradeUpgradeClusterOf1WithSnapshot|DowngradeUpgradeClusterOf3WithSnapshot|" +
    "DowngradeCancellation.*|ReleaseUpgrade|ReleaseUpgradeWithRestart|ClusterUpgradeAfterPromotingMembers|" +
    "MixVersionsSnapshotByAddingMember|MixVersionsSnapshotByMockingPartition|" +
    "V2DeprecationSnapshotMatches|V2DeprecationSnapshotRecover)$",
};

try {
  await Promise.all([
    symlink(wrapper, join(directory, "etcd")),
    symlink(await realpath(ctl), join(directory, "etcdctl")),
    symlink(await realpath(utl), join(directory, "etcdutl")),
    ...(lastRelease ? [symlink(await realpath(lastRelease), join(directory, "etcd-last-release"))] : []),
  ]);
  const child = spawn("go", ["test", "./tests/e2e", "-v", "-run", process.env.ETCD_E2E_RUN ?? suites[suite],
    "-count=1", "-timeout=20m", "-bin-dir=" + directory], {
    cwd: resolve(source), stdio: "inherit", env: { ...Object.fromEntries(Object.entries(process.env)
      .filter(([key]) => !key.startsWith("ETCDCTL_") && !["ETCD_REFERENCE_BINARY", "ETCDUTL_REFERENCE_BINARY",
        "ETCD_UPSTREAM_SOURCE", "ETCD_E2E_RUN", "ETCD_LAST_RELEASE_BINARY"].includes(key))), TMPDIR: shortDirectory ? join(shortDirectory, "t") : directory,
      GOTMPDIR: shortDirectory ? join(shortDirectory, "t") : directory },
  });
  for (const signal of ["SIGINT", "SIGTERM"]) process.on(signal, () => child.kill(signal));
  const code = await new Promise((done, reject) => {
    child.once("error", reject);
    child.once("exit", (status) => done(status ?? 1));
  });
  process.exitCode = code;
} finally {
  if (shortDirectory) await rm(shortDirectory, { recursive: true, force: true });
  await rm(directory, { recursive: true, force: true });
}
