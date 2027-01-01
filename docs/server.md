# Server operations

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

## Configuration files

Use `--config-file` to load server settings from YAML. The file supplies the server settings when selected. `ETCD_CONFIG_FILE` can also select the file.

~~~yaml
name: n1
data-dir: ./data/n1
listen-client-urls: http://127.0.0.1:2379
listen-peer-urls: http://127.0.0.1:2380
initial-advertise-peer-urls: http://127.0.0.1:2380
initial-cluster: n1=http://127.0.0.1:2380
snapshot-catchup-entries: 5000
enable-grpc-gateway: true
client-transport-security:
  auto-tls: false
~~~

~~~sh
node bin/etcd-ts.js --config-file ./etcd.yml
~~~

For environment and command-line configuration, use the `ETCD_` prefix and uppercase flag names with underscores, such as `ETCD_LISTEN_CLIENT_URLS`. Set each option through either the environment or the command line. Run `--help` for the available flags. Client and peer TLS options can be grouped under `client-transport-security` and `peer-transport-security`.

Duration settings in YAML accept integer nanoseconds, following the upstream configuration format. Duration strings such as `5s` also work. Command-line duration flags use strings such as `5s`.

## Single member

~~~sh
node bin/etcd-ts.js \
  --name default \
  --data-dir ./data/default \
  --listen-client-urls http://127.0.0.1:2379 \
  --listen-peer-urls http://127.0.0.1:2380
~~~

Each member owns a data directory. The server persists Raft entries in the etcd WAL and checkpoints MVCC, membership, leases, and authentication in the etcd backend. The active MVCC index and retained watch history live in memory.

A write is confirmed after its WAL record is on the disk of a majority. Requests that arrive together share one disk synchronization, so throughput grows with the number of parallel writers. The backend is a bbolt file that is changed in place: a checkpoint writes only the changed pages, whatever the size of the database.

A running member keeps `member/snap/db` locked, as etcd does. `etcdutl` and `bbolt` wait for that lock, so stop the member before you use them on its data directory, or run them on a saved snapshot.

At startup, the member saves a partial final WAL record with a `.broken` suffix before recovering all complete records.

## Three members

Use the same initial cluster and token on every member. Start the first member with the shared cluster configuration.

~~~sh
cluster='n1=http://127.0.0.1:2380,n2=http://127.0.0.1:2382,n3=http://127.0.0.1:2384'
node bin/etcd-ts.js --name n1 --data-dir ./data/n1 \
  --listen-client-urls http://127.0.0.1:2379 \
  --listen-peer-urls http://127.0.0.1:2380 \
  --initial-cluster "$cluster" --initial-cluster-token local-example
~~~

Start `n2` with client port 2381 and peer port 2382, and `n3` with client port 2383 and peer port 2384. Each member uses its own name and data directory.

Set `--initial-advertise-peer-urls` when a member's advertised peer address differs from its listen address. Its URLs match the member's entry in `--initial-cluster`. The embedded option is `initialAdvertisePeerUrls`.

For remote peers, use HTTPS URLs and provide a peer certificate, key, and trusted CA.

~~~sh
--peer-cert-file ./tls/peer.crt --peer-key-file ./tls/peer.key \
--peer-trusted-ca-file ./tls/ca.crt
~~~

The peer certificate should support server and client authentication and match the advertised hostname. The default peer transport follows etcd's Raft protocol. The `--peer-client-cert-auth` flag also enables peer certificate authentication with the system trust store.

Peer certificates with matching subject and issuer names are checked for a valid signature from the configured CA, validity, key usage, and certificate extensions. Hostname and peer-name restrictions apply to these certificates as well.

`--listen-peer-urls` accepts a comma-separated list. The programmatic API accepts `listenPeerUrls` and can use `peerClientTls` for a separate outgoing client certificate. The CLI equivalents are `--peer-client-cert-file` and `--peer-client-key-file`.

Peer listeners and advertised peer URLs also accept Unix sockets. Use `unix:///run/etcd/peer.sock` for a local socket or `unixs:///run/etcd/peer.sock` with peer TLS credentials. For interoperability with the upstream peer listener, use a relative socket name in the URL, such as `unix://peer-name:1`, and start both processes in the same directory.

## Membership

Add a learner through the cluster API, then start it with `--initial-cluster-state existing` and an initial cluster containing the current members and the new member. The joining process discovers its assigned ID from the cluster. Promote it after it catches up.

~~~ts
const { member } = await client.cluster.add(["https://n4.example.net:2380"], { isLearner: true });
// Start n4 with the shared cluster settings.
await client.cluster.promote(member.ID);
~~~

Embedded applications can use `createJoiningEtcdServer` for discovery and startup. Retain each member's data directory and cluster token across restarts.

`--max-learners` sets the maximum number of learners. The default is 1. Set the same limit on every member. The embedded option is `maxLearners`.

`--strict-reconfig-check=true` checks quorum health before membership changes. The embedded option is `strictReconfigCheck`, enabled by default. Wait for the voting members to remain connected for five seconds before changing a multi-member cluster.

## Errors of an embedded member

The functions of `etcd-typescript/server` and `start()` throw an `EtcdServerError` with one of these codes:

| `code` | Meaning |
| --- | --- |
| `INVALID_OPTIONS` | Check required options, their values and combinations |
| `INVALID_DATA_DIR` | Verify directory integrity and the member identity |
| `INVALID_SNAPSHOT` | Supply the complete bytes of a valid snapshot to `restoreSnapshot` |
| `DISCOVERY_FAILED` | Check that the expected members are reachable and match the discovery options |
| `FILE_LOCK_UNAVAILABLE` | Build the native file lock with Python and a C compiler installed |
| `DATA_DIR_IN_USE` | Another member is using the data directory |
| `SERVER_CLOSED` | Start the member first, or create a new member after closing one |

`waitForReady()` rejects with an `EtcdError` with the code `UNAVAILABLE` when the cluster is still awaiting a leader after `requestTimeoutMs`. Errors of Node.js keep their own code, such as `EADDRINUSE` for a port that is taken.

## Client access

An embedded member can listen on port 0. Once `start()` resolves, `server.clientUrls` lists the addresses with the chosen ports, and the member announces them to the cluster unless `advertiseClientUrls` is set.

Client URLs serve native gRPC and the HTTP JSON gateway, including `/health`, `/livez`, `/readyz`, `/version`, and `/metrics`. Set `--listen-client-http-urls` to serve HTTP on separate listeners and reserve client URLs for gRPC. An additional HTTP listener can be configured with `--listen-gateway-url`.

The metrics endpoint includes the member ID, server and cluster versions, leader and learner status, committed and applied indexes, backend quota, database size, key-value operations, leases, watches, and gRPC calls.

## Runtime profiling

Set `--enable-pprof` or the embedded option `enablePprof` to expose profiling on client listeners. Debug logging also enables the endpoints. The CPU and heap profiles use the pprof format and contain Node.js runtime samples. The profiling index lists the available endpoints.

~~~sh
curl -o cpu.pb.gz 'http://127.0.0.1:2379/debug/pprof/profile?seconds=10'
go tool pprof -top cpu.pb.gz
curl -o heap.pb.gz 'http://127.0.0.1:2379/debug/pprof/heap'
go tool pprof -top heap.pb.gz
~~~

Use `?debug=1` for a readable heap summary and `?gc=1` to collect garbage first. The heap endpoint also accepts `seconds` to report changes over an interval. Keep profiling on a trusted listener because profiles can include program paths and runtime information.

Client listeners also accept Unix socket URLs such as `unix:///run/etcd/client.sock`. Use `unixs:///run/etcd/localhost` with TLS credentials for a secure socket.

For HTTPS, provide `--cert-file` and `--key-file`. Adding `--trusted-ca-file` requires trusted client certificates. Enable `--client-cert-auth` to use their common names for gRPC authentication. Use `--client-crl-file` or `--peer-crl-file` to check certificate revocation lists. The server reloads the list for each connection.

Use `--client-cert-allowed-hostname` to restrict client certificates by hostname. Peer certificates can be restricted with `--peer-cert-allowed-cn` or `--peer-cert-allowed-hostname`. Each setting accepts comma-separated names.

For local HTTPS, `--auto-tls` and `--peer-auto-tls` generate certificates in the data directory's `fixtures/client` and `fixtures/peer` folders. `--self-signed-cert-validity` sets their lifetime in years, with a default of 1. The embedded options are `autoTls`, `peerAutoTls`, and `selfSignedCertValidityYears`.

Automatic peer TLS provides unauthenticated encryption for local environments. Configure the peer CA, certificate, and key for authenticated cluster connections.

To enable password authentication, create the root user and grant its root role first.

~~~ts
const bootstrap = new EtcdClient({ endpoints: ["https://etcd.example.net:2379"], tls: { rootCertificates: ca } });
await bootstrap.auth.addUser("root", rootPassword);
await bootstrap.auth.grantRole("root", "root");
await bootstrap.auth.enable();
bootstrap.close();
~~~

Use a client configured with the user name and password after enabling authentication. Grant application roles the keys they need:

~~~ts
await client.auth.addRole("app");
await client.auth.grantPermission("app", { permType: "READWRITE", key: "/app/", prefix: true });
await client.auth.addUser("web", webPassword);
await client.auth.grantRole("web", "app");
~~~

The default simple token lasts 300 seconds. Set `--auth-token-ttl` to choose its lifetime.

`--bcrypt-cost` sets the password hashing cost. The default is 10. Values from 4 through 31 are supported, and other values use the default. The embedded option is `bcryptCost`.

The optional native bcrypt package accelerates password verification. The portable implementation is used as the fallback for the native package.

For signed tokens, configure each member with the same JWT signing method and key material.

~~~sh
--auth-token 'jwt,sign-method=RS256,priv-key=./tls/jwt.key,pub-key=./tls/jwt.pub,ttl=5m'
~~~

The embedded API accepts `authToken: { type: "jwt", signMethod: "RS256", privateKey, publicKey, ttlMs: 300000 }`. Public-key-only members can verify tokens. Use a signing member for password authentication. Supported methods include HS256, HS384, HS512, RS256, RS384, RS512, PS256, PS384, PS512, ES256, ES384, ES512, and EdDSA. HMAC methods use the private-key file as the shared key.

## Snapshots and recovery

Save the blobs from `client.maintenance.snapshot()` in order. The final blob contains the SHA-256 checksum. Store the resulting file with restricted access because it includes authentication state.

Restore into a new directory.

~~~sh
node bin/etcd-ts.js restore --snapshot ./backup.snap \
  --data-dir ./data/restored --initial-cluster-token restored-cluster \
  --bump-revision 1000000 --mark-compacted
~~~

Start the restored member with the same name, token, and peer configuration. A revision bump with compaction lets existing watchers refresh their state. For a restored cluster, restore each member from the same snapshot with the new shared initial cluster configuration.

For recovery from a lost quorum, stop the original members and start the selected member with `--force-new-cluster`. The member writes its single-member configuration to the WAL and retains committed data. Rebuild the cluster by adding members to the recovered member. The embedded option is `forceNewCluster: true`.

Use `--wal-dir PATH` to place the write-ahead log on a dedicated filesystem. Supply the same path at restore and startup. The restore destination for the WAL must be new. The embedded API accepts `walDir` for both operations.

## Bootstrap discovery

DNS discovery uses `--discovery-srv DOMAIN` to query `_etcd-server-ssl._tcp` and `_etcd-server._tcp` SRV records. Add `--discovery-srv-name NAME` for a service suffix. The local advertised peer URL must match a discovered record.

For v3 registry discovery, set `/_etcd/registry/TOKEN/_config/size` in the discovery cluster to the desired member count. Start each member with its own name and advertised peer URL, plus `--discovery-endpoints URLS --discovery-token TOKEN`. Members register and wait for the requested count. Use the discovery TLS and authentication flags to connect to a secured registry.

The embedded API provides `resolveBootstrap(serverOptions, discoveryOptions)` to resolve either discovery method before calling `createEtcdServer`. Existing members reuse their stored cluster identity on restart.

## Runtime settings

`--snapshot-count` controls the number of Raft entries between snapshots. `--snapshot-catchup-entries` controls the entries retained for lagging peers after a snapshot. `--max-request-bytes` and `--max-txn-ops` configure the write request size and transaction operation limits. The defaults are 1.5 MiB and 128 operations. The programmatic API also accepts heartbeat, election, and request timeouts. Use `--debug` for structured state logs. Call `close()` during application shutdown. The CLI handles SIGINT and SIGTERM.

For a write-heavy member, a smaller snapshot interval and catch-up window can
reduce the number of Raft entries held in memory. For example, try
`--snapshot-count=1000 --snapshot-catchup-entries=500` and measure against
your workload. A lagging peer can catch up through a snapshot. MVCC compaction
releases old key versions separately, and process RSS can remain above its
initial value while the runtime retains allocated memory.

Client requests begin after the member publishes its attributes through Raft. The embedded `waitForReady()` method waits for this publication. Separate metrics listeners remain available during startup.

The client listener serves the JSON gateway by default. Set `--enable-grpc-gateway=false` or `enableGrpcGateway: false` to serve gRPC and operational HTTP endpoints alone.

Use `--listen-metrics-urls http://127.0.0.1:2381` to expose metrics and health checks on a separate listener. The embedded API accepts `listenMetricsUrls`.

`--heartbeat-interval` and `--election-timeout` use milliseconds and default to 100 and 1000. Set the election timeout to at least five heartbeat intervals. The minimum lease TTL follows the election timing. The leader measures elapsed lease time with a monotonic clock, so adjusting the system clock preserves the remaining lifetime of active leases.

Set `--grpc-keepalive-interval` and `--grpc-keepalive-timeout` with duration values such as `2h` and `20s`. Use `--log-level`, `--log-format`, and `--log-outputs` to select the log detail, format, and destinations. The formats are `json` and `console`. Destinations may include `stdout`, `stderr`, or file paths.

Set `--max-concurrent-streams` to limit gRPC streams per connection. Set `--cors` to a comma-separated list of origins and `--host-whitelist` to a comma-separated list of HTTP hostnames. The embedded options are `grpcMaxConcurrentStreams`, `cors`, and `hostWhitelist`.

Use `--tls-min-version` and `--tls-max-version` with `TLS1.2` or `TLS1.3` for client and peer listeners. `--cipher-suites` accepts the etcd TLS suite names available in the runtime. The embedded options are `tlsMinVersion`, `tlsMaxVersion`, and `cipherSuites`.

Raft pre-voting is enabled by default. Set `--pre-vote=false` or `preVote: false` to disable it.

`--max-snapshots` and `--max-wals` control retained snapshot and WAL files. Each defaults to 5. A value of 0 retains all files. WAL files needed for recovery remain locked until a newer snapshot releases them.

`--backend-batch-interval` and `--backend-batch-limit` control backend checkpoint batches. The defaults are 100 ms and 10,000 operations. The embedded options are `backendBatchIntervalMs` and `backendBatchLimit`.

`--quota-backend-bytes` sets the backend quota. The default is 2 GiB. A value of 0 selects the default, and a negative value disables the quota. A quota alarm allows reads and deletions while the member's writes are capped. Compact and defragment the backend, then disarm the alarm to resume writes.

`--auto-compaction-mode periodic --auto-compaction-retention 1h` keeps approximately one hour of history. A unitless number is interpreted as hours. Revision mode accepts a revision count and compacts every five minutes. Set retention to 0 to leave automatic compaction disabled.

`--feature-gates LeaseCheckpoint=true` enables periodic checkpoints for long-lived leases. Checkpoints preserve the remaining TTL through leadership changes and are persisted in the backend. The embedded API also accepts `leaseCheckpointIntervalMs` to set the checkpoint interval.

The server accepts the v3.7 feature gates through `--feature-gates` or the embedded `featureGates` option. The available settings are `InitialCorruptCheck`, `CompactHashCheck`, `LeaseCheckpoint`, `LeaseCheckpointPersist`, `FastLeaseKeepAlive`, `PriorityRequest`, `SetMemberLocalAddr`, `StopGRPCServiceOnDefrag`, and `TxnModeWriteWithSharedBuffer`. `TxnModeWriteWithSharedBuffer` and `FastLeaseKeepAlive` are enabled by default.

`InitialCorruptCheck` compares a restarting member's data hash with available peers before opening its listeners. Set `--corrupt-check-time` to run periodic checks and `CompactHashCheck=true` to check stored compaction hashes. The compaction check interval defaults to one minute and can be set with `--compact-hash-check-time`.

`StopGRPCServiceOnDefrag` updates the gRPC health status during defragmentation. `PriorityRequest` gives lease revocations a larger committed-index allowance under load. `SetMemberLocalAddr` uses the first specified non-loopback advertised peer address for outgoing peer connections.

`--watch-progress-notify-interval` or the `watchProgressNotifyIntervalMs` server option controls periodic watch progress notifications. The default interval is 10 minutes, with a small random delay to distribute notifications.

## Storage and request tuning

`--compaction-batch-limit` and `--compaction-sleep-interval` control the size and spacing of physical compaction batches. A physical compaction request waits for the corresponding backend work to finish.

`--backend-bbolt-freelist-type` selects `array` or `map` storage allocation. Set `--bootstrap-defrag-threshold-megabytes` to a positive value to reclaim that amount of free backend space at startup. The embedded options are `freelistType` and `bootstrapDefragThresholdMegabytes`.

Node.js keeps memory for short-lived objects, which adds up under constant load. A smaller young generation lowers the memory of a member at the same measured speed. With 20,000 keys under load, memory use fell from about 420 MB to 240 MB.

~~~sh
NODE_OPTIONS=--max-semi-space-size=4 npx etcd --data-dir ./data/default
~~~

WAL and backend writes use filesystem synchronization by default. `--memory-mlock` keeps backend pages resident when the operating system permits locking. Set `--unsafe-no-fsync` to skip synchronization for disposable workloads.

`--raft-read-timeout` and `--raft-write-timeout` control peer connection timeouts, with a minimum of five seconds. `--initial-election-tick-advance` controls the initial election advance for multi-member clusters. `--downgrade-check-time` sets the version check interval.

## Observability

`--metrics extensive` adds gRPC handling-time histograms to `/metrics`. Use `--warning-apply-duration` and `--warning-unary-request-duration` to set warning thresholds. `--grpc-keepalive-min-time` sets the minimum interval for client pings on active streams.

For file logging, `--enable-log-rotation` enables rotation and `--log-rotation-config-json` accepts settings such as `{"maxsize":100,"maxbackups":5,"compress":true}`. The size is in MiB and `maxage` is in days.

Enable OTLP/gRPC export with `--enable-distributed-tracing` and set `--distributed-tracing-address` to the collector address. Use `--distributed-tracing-service-name` and `--distributed-tracing-instance-id` to identify the service and member. `--distributed-tracing-sampling-rate` selects root spans per million. Incoming sampled trace contexts are preserved.
