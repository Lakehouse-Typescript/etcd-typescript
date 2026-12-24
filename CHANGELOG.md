# Changelog

## Unreleased

### Breaking changes

- `EtcdError.code` is now a name such as `"NOT_FOUND"` or `"UNAVAILABLE"`. The number of the gRPC status moved to `EtcdError.status`. Replace `error.code === RpcCode.NotFound` with `error.code === "NOT_FOUND"` or `error.status === RpcCode.NotFound`.
- Members throw `EtcdServerError` with a `code` such as `"INVALID_OPTIONS"` or `"DATA_DIR_IN_USE"` when they cannot start.
- TypeScript only: revisions, lease IDs, and comparisons have narrower types, and responses of a typed transaction follow its operations.
- A running member keeps its database file locked, as etcd does. Stop the member before you run `etcdutl` or `bbolt` on its data directory.

### Client

- Each call takes one options object with camelCase names. The earlier forms still work and are marked as deprecated.
- `as: "text"`, `as: "json"`, or a schema chooses the type of the values that come back.
- Clients, sessions, locks, elections, and servers support `await using`.
- `require("etcd-typescript")` works in CommonJS.
- When a token expires, parallel calls, snapshots, range streams, and lease renewals sign in again. Before, sessions and locks were lost. A caller that gives up no longer ends the sign-in of the others.
- A `lock` or `campaign` call that times out no longer deletes a lock that the session already holds, and no longer leaves one behind.
- A session ends no later than its lease in etcd, because the time counts from before each renewal.
- After a write timed out, the next call uses another endpoint.
- A watch goes on after a proxy reset its connection.
- `session.close()` accepts a lease that is already gone, and `lease.keepAlive()` works again after `stop()`.
- A wrong option such as `sortOrder: "SIDE"` gives `INVALID_ARGUMENT`.

### Server

- Writes that arrive together share one disk synchronization, and a member confirms them only after a majority has them on disk.
- The database is changed in place. A checkpoint writes the changed pages in place of the whole file.
- Snapshots are streamed from the database without holding a second copy in memory.
- Counting keys, revoking leases, reading ranges, and sending watch events take less time and memory.
- `server.clientUrls` holds the real addresses when a port is 0.
- A single member becomes leader at once after its start.
- A malformed watch request over HTTP no longer ends the process.
- A watch can catch up with a history of any size. A slow reader stays behind without using memory on the server, and gets every event.
- The leader stays in contact with a member while a snapshot or a slow disk keeps it busy. Before, a transfer longer than an election could leave the cluster without a leader.
- A second change of the members waits until the first is applied.
- A compaction that a restart interrupted no longer raises a false `CORRUPT` alarm.
- The HTTP gateway returns the names of enum values, such as `"READWRITE"`.

### Package

- Dependencies use `^` ranges, so that a new major version of a dependency cannot break an installation.
