# etcd TypeScript — Distributed key-value store and gRPC client

Run an etcd member in Node.js or connect to a cluster with the TypeScript client. Watch keys, coordinate writes with transactions and keep temporary entries alive with leases.

Node.js 22.15+ · [`etcd-typescript` on npm](https://www.npmjs.com/package/etcd-typescript) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/etcd-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/etcd-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

<a id="install"></a>

## Quick start

Use Python and a C compiler to build the local server’s native file lock. For an existing cluster, install the package and [connect the client](#use-the-client).

~~~sh
npm install etcd-typescript
~~~

## Run a member

Start a local member with a fresh data directory.

~~~sh
npx etcd --data-dir ./data/default
~~~

## Use the client

Keep the member running. Save the following as `message.mjs` and run
`node message.mjs` twice. Both reads print `hello`. With a fresh data
directory the transaction prints `true` on the first run and `false` on
the second. The first run creates `/app/version` and the next finds it in place.

~~~js
import { EtcdClient, compare, op } from "etcd-typescript";

const client = new EtcdClient({ endpoints: ["http://127.0.0.1:2379"] });
try {
  await client.put("/app/message", "hello");
  console.log(await client.get("/app/message", { as: "text" }));
  const result = await client.transaction()
    .if(compare("/app/version", "CREATE", "EQUAL", "0"))
    .then(op.put("/app/version", "1"))
    .commit();
  console.log(result.succeeded);
} finally {
  client.close();
}
~~~

The member listens for clients on port `2379` and peers on port `2380`. Press Ctrl+C to stop it.

## Guides

[Client API](docs/client.md) · [Embed a server](https://github.com/Lakehouse-Typescript/etcd-typescript/blob/main/GUIDE.md#embed-the-server) · [Cluster operations](docs/server.md) · [Build from source](https://github.com/Lakehouse-Typescript/etcd-typescript/blob/main/GUIDE.md#build)
