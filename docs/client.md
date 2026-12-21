# Client API

## Keys and transactions

Keys and values accept strings or `Uint8Array`. Reads return buffers. Revisions, lease IDs, and other 64-bit values are returned as decimal strings; requests accept strings, bigint, or safe integers.

~~~ts
import { EtcdClient, compare, op } from "etcd-typescript";

const client = new EtcdClient({ endpoints: ["http://127.0.0.1:2379"] });
try {
  const current = await client.range({ key: Buffer.from("/app/config") });
  const revision = current.kvs[0]?.mod_revision ?? "0";
  const updated = await client.transaction()
    .if(compare("/app/config", "MOD", "EQUAL", revision))
    .then(op.put("/app/config", "ready"))
    .else(op.range("/app/config"))
    .commit();

  const entries = await client.getPrefix("/app/");
  console.log(updated.succeeded, entries.kvs.length);
} finally {
  client.close();
}
~~~

`range` supports historical revisions, sorting, limits, revision filters, and key or count projections. `put` and `delete` can return previous values. `compact` removes history through a revision. `rangeStream` yields partial responses on servers that support the v3.7 stream.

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

Watches resume from the last delivered revision when an endpoint becomes unavailable. A compacted starting revision raises `CompactedError`, which includes the compacted revision. Abort the signal to stop a watch.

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

Sessions renew their leases. `client.election(name, session)` provides campaign, proclaim, leader, observe, and resign operations. Pass `timeoutMs` or a signal to `lock` and `campaign` to bound acquisition time. Use `grantLease` to create a lease, then call its `keepAlive` or `revoke` method. The client also provides `leaseTimeToLive`, `listLeases`, and `revokeLease`.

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

TLS credentials are buffers containing PEM data. Username and password authentication obtains and refreshes tokens as needed. Close the client when its channels are no longer needed.
