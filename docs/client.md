# Client API

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Keys and transactions](#keys-and-transactions) · [Text and JSON values](#text-and-json-values) · [Options](#options) · [Watches and leases](#watches-and-leases) · [Administration](#administration) · [Errors](#errors) · [Connections](#connections)

## Keys and transactions

Keys and values accept strings or `Uint8Array`. Reads return buffers, or [text and JSON](#text-and-json-values) with the `as` option. Revisions, lease IDs, and other 64-bit values are returned as decimal strings; requests accept the same strings, bigint, or safe integers. Calculate with `BigInt(revision) + 1n`. TypeScript rejects `revision + 1`, which would append a digit.

~~~ts
import { EtcdClient, compare, op } from "etcd-typescript";

const client = new EtcdClient({ endpoints: ["http://127.0.0.1:2379"] });
try {
  const current = await client.range("/app/config");
  const revision = current.kvs[0]?.mod_revision ?? "0";
  const updated = await client.transaction()
    .if(compare("/app/config", "MOD", "EQUAL", revision))
    .then(op.put("/app/config", "ready"))
    .else(op.range("/app/config"))
    .commit();

  if (!updated.succeeded) {
    console.log("changed in the meantime:", updated.responses[0].response_range.kvs[0]?.value.toString());
  }

  const entries = await client.getPrefix("/app/");
  console.log(entries.kvs.length);
} finally {
  client.close();
}
~~~

`compare(key, target, result, value)` takes text or bytes for the `VALUE` target and a 64-bit integer for `VERSION`, `CREATE`, `MOD`, and `LEASE`. An absent key has creation revision 0. Use `compare(key, "CREATE", "EQUAL", 0)` to create it only on the first write.

`succeeded` tells which operations ran. `responses` lists their results in the same order, typed by the operations of the chain. To add operations in a loop, annotate the variable as `Transaction` and check each response for the field it carries. A transaction runs only when you call `commit()`.

## Text and JSON values

Pass `as` to `get`, `range`, `getPrefix`, `watch`, `leader`, or `observe` to choose what comes back. Keys are strings with each choice.

| `as` | Type of the value |
| --- | --- |
| Default | `Buffer`, and the key is a `Buffer` too |
| `"text"` | `string` |
| `"json"` | `unknown`, parsed |
| a schema | the output type of the schema |
| `{ decode: bytes => ... }` | the resolved result of a decoder that receives the stored `Buffer` |

~~~ts
import { z } from "zod";

const Job = z.object({ state: z.enum(["queued", "done"]), attempts: z.number() });

await client.put("/jobs/1", JSON.stringify({ state: "queued", attempts: 0 }));
const job = await client.get("/jobs/1", { as: Job });
console.log(job?.state, job?.attempts);

for await (const { events = [] } of client.watch("/jobs/", { prefix: true, as: Job })) {
  for (const event of events) {
    if (event.type === "PUT") console.log(event.kv.key, event.kv.value.state);
    else console.log(event.kv.key, "was deleted");
  }
}
~~~

Use a Standard Schema from Zod, Valibot, ArkType or another compatible library. You can also pass a function that returns the checked value.

JSON parsing and schema validation errors raise `InvalidValueError`. Its `code`, `key`, `revision` and `issues` describe the problem while keeping the stored value private. A watch delivers preceding changes before it ends with this error. To skip the value and later changes in the same transaction, resume with `startRevision: BigInt(error.revision) + 1n`.

### Read an exact checkpoint

Pass a decoder object to read the original bytes. For example, a producer can store
an eight-byte unsigned cursor and a consumer can recover all 64 bits as a `bigint`.

~~~ts
import type { ValueDecoder } from "etcd-typescript";

const cursor: ValueDecoder<bigint> = { decode: bytes => bytes.readBigUInt64BE() };
const data = Buffer.alloc(8);
data.writeBigUInt64BE(9007199254740993n);
await client.put("/imports/events", data);
const offset = await client.get("/imports/events", { as: cursor });
console.log(offset); // 9007199254740993n
~~~

A decoder can also return a promise. Use `{ decode: bytes => deserialize(bytes) }`
for BSON or supply your own JSON parser with `{ decode: bytes => parse(bytes.toString("utf8")) }`.
A plain function passed as `as` continues to receive parsed JSON.

Watches decode current and previous values. Delete events carry `undefined` for
the current value. Key-only reads skip decoding. A thrown or rejected decoder
raises `InvalidValueError` with code `INVALID_VALUE`, the key and the revision of the
change. The error keeps the stored bytes and decoder message private.

## Options

Each call takes one options object with camelCase names. It also holds `signal` and `timeoutMs`.

~~~ts
const lease = await client.grantLease(60);
await client.put("/jobs/1", "queued", { lease, previous: true });

const newest = await client.range("/jobs/", {
  prefix: true,
  sortTarget: "MOD",
  sortOrder: "DESCEND",
  limit: 10,
  timeoutMs: 2000,
});
for (const kv of newest.kvs) console.log(kv.key.toString(), kv.mod_revision);

await client.delete("/jobs/", { prefix: true });
~~~

| Call | Options besides `signal` and `timeoutMs` |
| --- | --- |
| `get` | `as`, `revision`, `serializable` |
| `range`, `rangeStream` | `as` (`range` only), `prefix`, `rangeEnd`, `limit`, `sortTarget`, `sortOrder`, `keysOnly`, `countOnly`, `revision`, `serializable`, `minModRevision`, `maxModRevision`, `minCreateRevision`, `maxCreateRevision` |
| `getPrefix` | `range` options, with `prefix` and `rangeEnd` managed automatically |
| `put` | `lease`, `previous`, `ignoreValue`, `ignoreLease` |
| `delete` | `prefix`, `rangeEnd`, `previous` |
| `compact` | `physical` |
| `grantLease` | `id` |

`op.range`, `op.put`, and `op.delete` accept the same names inside a transaction, and `compare` accepts `prefix` and `rangeEnd` as a last argument. Responses keep the protobuf field names, such as `prev_kv` and `mod_revision`.

`compact` removes history through a revision. `rangeStream` yields partial responses on servers that support the v3.7 stream.

## Watches and leases

~~~ts
const controller = new AbortController();
for await (const response of client.watch("/app/", {
  prefix: true,
  previous: true,
  signal: controller.signal,
})) {
  for (const event of response.events ?? []) {
    console.log(event.type, event.kv.key.toString());
  }
}
~~~

Watches resume from the last delivered revision after an endpoint disconnects. A compacted starting revision raises `CompactedError`, which includes the compacted revision. Abort the signal to stop one watch. Calling `client.close()` ends all watches on that client. A pending `next()` finishes with `done: true`.

~~~ts
const session = await client.session(30);
const mutex = client.mutex("/locks/config", session);
try {
  await mutex.lock();
  // Work while the session owns the lock.
} finally {
  await mutex.unlock();
  await session.close();
}
~~~

With `await using`, the end of the block releases the lock and closes the session:

~~~ts
await using session = await client.session(30);
await using mutex = client.mutex("/locks/config", session);
await mutex.lock();
~~~

A lock belongs to the session, so two mutexes with the same name and session hold it together, and it is free after both released it. `mutex.held` tells whether the lock is still yours. To write only while you hold it, let etcd check the ownership in the same transaction:

~~~ts
const result = await client.transaction()
  .if(mutex.isOwner())
  .then(op.put("/app/config", "ready"))
  .commit();
if (!result.succeeded) throw new Error("The lock was lost");
~~~

Sessions renew their leases automatically. A connection outage lasting a full lease period lets another client take the lock. Pass `session.signal` to work that requires the lock so it stops when the signal aborts.

`client.election(name, session)` provides campaign, proclaim, leader, observe, and resign operations. Pass `timeoutMs` or a signal to `lock` and `campaign` to bound acquisition time. Use `grantLease` to create a lease, then call its `keepAlive` or `revoke` method. The client also provides `leaseTimeToLive`, `listLeases`, and `revokeLease`.

## Administration

`client.cluster` provides member listing, addition, removal, updates, and learner promotion. `client.auth` manages users, roles, permissions, and authentication. `client.maintenance` provides status, alarms, hashes, defragmentation, leadership transfer, and snapshot streaming.

~~~ts
const status = await client.maintenance.status();
const members = await client.cluster.list();
console.log(status.leader, members.members);
~~~

`client.rpc(service, method, request)` exposes unary methods using the protobuf field names. `client.readStream` exposes server streaming methods. The service names are `KV`, `Watch`, `Lease`, `Cluster`, `Maintenance`, `Auth`, `Lock`, and `Election`.

Use `client.bidiStream` for bidirectional methods such as `Watch.Watch` and `Lease.LeaseKeepAlive`. It returns a Node.js gRPC duplex stream with `write`, async iteration, and `cancel`. Field names follow the protobuf definitions.

~~~ts
const stream = await client.bidiStream<{ create_request: { key: Buffer } }, { created?: boolean }>("Watch", "Watch");
try {
  stream.write({ create_request: { key: Buffer.from("/app/config") } });
  for await (const response of stream) {
    console.log(response.created);
    break;
  }
} finally {
  stream.cancel();
}
~~~

Pass an abort signal or `timeoutMs` to set the stream lifetime. Omit `timeoutMs` to keep the stream open until it is closed or canceled.

## Errors

A failed call throws an `EtcdError`. Its `code` is a name, `status` is the number of the gRPC status, and the stack leads to the line that made the call.

~~~ts
import { EtcdError } from "etcd-typescript";

try {
  await client.put("/jobs/1", "queued", { lease: savedLease });
} catch (error) {
  if (error instanceof EtcdError && error.code === "NOT_FOUND") console.log("The lease has ended");
  else throw error;
}
~~~

| `code` | Meaning |
| --- | --- |
| `INVALID_ARGUMENT` | Wrong options, an empty key, or a wrong user name or password |
| `UNAVAILABLE` | All endpoints are unreachable, or the cluster is awaiting a leader |
| `DEADLINE_EXCEEDED` | `timeoutMs` passed. A write may still have taken effect |
| `CANCELLED` | The signal was aborted. `cause` holds its reason |
| `NOT_FOUND` | The requested lease or member is absent. Check the ID against the current lease or member list |
| `OUT_OF_RANGE` | The revision was compacted or lies in the future |
| `FAILED_PRECONDITION` | Check the required state. For example, start a new lock session after the previous session ends |
| `PERMISSION_DENIED`, `UNAUTHENTICATED` | Check the user’s access to the key or renew the authentication token |
| `RESOURCE_EXHAUSTED` | The storage quota is used up, or a message is too large |

`CompactedError` from a watch is an `EtcdError` with the compacted `revision`. Use `InvalidValueError.issues` to match the stored data to the format required by `as`.

## Connections

Provide multiple endpoints for failover. Unary reads can retry across endpoints; writes return an error when their outcome is uncertain. Options on individual calls accept `signal` and `timeoutMs`.

~~~ts
const client = new EtcdClient({
  endpoints: ["https://etcd.example.net:2379"],
  tls: {
    rootCertificates: ca,
    privateKey: key,
    certificateChain: cert,
  },
  username,
  password,
});
~~~

TLS credentials are buffers containing PEM data. Username and password authentication obtains and refreshes tokens as needed. Close the client after use, or create it with `await using`.
