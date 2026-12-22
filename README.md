# etcd-typescript

A TypeScript etcd client and clustered server for Node.js, targeting etcd v3.7.0. The client uses native gRPC. The server uses etcd's Raft transport, WAL and backend formats for interoperability with upstream members and tools.

## Install

~~~sh
npm install etcd-typescript
~~~

The client works on its own. The server also uses a native file lock, built during installation when Python and a C compiler are available. Run `npm rebuild etcd-typescript` after installing those tools to retry. In a source checkout, use `npm run build:native` to require a successful build.

## Build

Requires Node.js 22.15 or later, Python, and a C compiler for the native file lock.

~~~sh
npm install
npm run build
npm test
~~~

## Run a member

~~~sh
node bin/etcd-ts.js --data-dir ./data/default
~~~

The client endpoint is `http://127.0.0.1:2379` and the peer endpoint is `http://127.0.0.1:2380`. Run `node bin/etcd-ts.js --help` for options.

## Use the client

~~~ts
import { EtcdClient, compare, op } from "etcd-typescript";

const client = new EtcdClient({ endpoints: ["http://127.0.0.1:2379"] });
try {
  await client.put("/app/message", "hello");
  console.log((await client.get("/app/message"))?.toString());
  const result = await client.transaction()
    .if(compare("/app/version", "CREATE", "EQUAL", "0"))
    .then(op.put("/app/version", "1"))
    .commit();
  console.log(result.succeeded);
} finally {
  client.close();
}
~~~

## Embed the server

~~~ts
import { createEtcdServer } from "etcd-typescript/server";

const server = createEtcdServer({ dataDir: "./data/default" });
await server.start();
await server.waitForReady();
// Call await server.close() during shutdown.
~~~

## Guides

- [Client API](docs/client.md)
- [Server and cluster operations](docs/server.md)
- [Protocol and storage compatibility](docs/compatibility.md)

The protocol definitions come from [etcd v3.7.0](https://github.com/etcd-io/etcd/tree/v3.7.0/api) and are distributed under the Apache License 2.0.
