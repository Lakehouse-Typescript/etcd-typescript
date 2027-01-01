# Compatibility

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

## Protocol

The gRPC services and message fields follow [etcd v3.7.0](https://github.com/etcd-io/etcd/tree/v3.7.0/api). The client can connect to upstream and TypeScript servers. The client listener also serves the v3 JSON gateway using protobuf JSON encoding, including base64 byte fields. TLS listeners support HTTP/2 for both gRPC and the gateway.

The server provides key ranges and range streams, transactions, revision history and compaction, watches, leases, user and role management, locks, elections, membership, and maintenance. It also exposes the standard gRPC health service.

## Cluster and storage

The default peer transport exchanges etcd Raft messages. TypeScript and upstream members can share a cluster. Member data uses the etcd WAL, Raft snapshot, and bbolt backend formats. Snapshot streams include the checksum used by etcd's restore tools.

The embedded server also offers a TypeScript peer transport for deployments that use a shared peer secret. Select `peerProtocol: "native"` and provide at least 32 bytes of secret material for a multi-member cluster.

## Verification

`npm test` exercises the local server and client. It includes members that are killed while they write, and database commits that are cut off at every write. The reference suite compares behavior with etcd v3.7.0 and exercises mixed clusters, membership, snapshot recovery, and data-directory handoff.

Run `npm run check:protocol` after installing development dependencies to compare every message field, enum, service, streaming method, and HTTP gateway route with the bundled v3.7.0 definitions.

The tests also compare the message encoder with protobufjs, byte for byte. The audit covers all 117 messages, 261 fields, 10 enums, 8 services, 49 RPC methods, and 51 gateway routes. The reference suite also compares transaction revisions, compaction, watch fragments, lease timing, authentication, and cluster operations with the release server.

~~~sh
ETCD_REFERENCE_BINARY=/path/to/etcd \
ETCDCTL_REFERENCE_BINARY=/path/to/etcdctl \
ETCDUTL_REFERENCE_BINARY=/path/to/etcdutl \
npm run test:reference
~~~

The `etcdctl` interoperability check runs when `ETCDCTL_REFERENCE_BINARY` is set. It also checks the saved snapshot with `etcdutl` when that binary is provided.

To run the selected upstream end-to-end cases against the TypeScript server, provide the v3.7.0 source tree and release tools.

~~~sh
ETCD_UPSTREAM_SOURCE=/path/to/etcd-v3.7.0 \
ETCDCTL_REFERENCE_BINARY=/path/to/etcdctl \
ETCDUTL_REFERENCE_BINARY=/path/to/etcdutl \
npm run test:upstream
~~~

The same environment also supports `npm run test:upstream:cluster` for membership changes, rolling upgrades, peer listeners, and snapshot operations. Run `npm run test:upstream:recovery` for forced recovery, revision bumps, and compacted watches. Use `npm run test:upstream:operations` for configuration, logging, and peer certificate checks. Each suite builds the package before running the release tests.

For rolling upgrades and downgrades across minor releases, set `ETCD_LAST_RELEASE_BINARY` to the previous minor release server and run `npm run test:upstream:upgrade` with the same environment.

The test adapter reports readiness to the upstream harness and uses bcrypt cost 4 for the test processes. Set `ETCD_E2E_RUN` to select a different Go test expression. Local TLS tests cover common-name rejection and self-issued certificate chains. Peer certificate policies are enforced before Raft requests are processed. Rejected peers can receive a connection error after the TLS handshake. The operations selection uses local coverage for the certificate-name checks in `TestEtcdPeerCNAuth` and `TestEtcdPeerMultiCNAuth`, whose upstream assertions also check Go's handshake alerts.

To compare mixed clusters with the previous minor release, set `ETCD_LAST_RELEASE_BINARY` and run `npm run test:previous`.

The MVCC index and retained watch history reside in memory. Compact history periodically and size members for their working sets. The default 2 GiB backend quota uses allocated bbolt pages. Compaction makes pages available for reuse, and defragmentation returns unused space. Configure the quota with `--quota-backend-bytes` for the deployment. Exercise failover, recovery, and capacity under the expected workload before deployment.
