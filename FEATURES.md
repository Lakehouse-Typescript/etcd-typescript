# etcd TypeScript features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

## Work with keys

- Use the gRPC client to read and write keys, execute transactions and attach leases.
- Page through a prefix at a fixed revision for a consistent view.

## Watch changes

- Observe key updates from a chosen revision and stop the watch with a signal.
- Recover after compaction by taking a fresh snapshot and resuming from the next revision.

## Run a cluster

- Start an etcd member as a process or embed the server in an application.
- Use Raft transport and persistent write-ahead logs to coordinate members.

[Use the client](README.md#use-the-client) · [Page a prefix at one revision](GUIDE.md#page-a-prefix-at-one-revision) · [Recover a compacted watch](GUIDE.md#recover-a-compacted-watch) · [Server guide](docs/server.md)
