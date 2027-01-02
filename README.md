# etcd TypeScript - Distributed key-value store and gRPC client for Node.js

Run an etcd key-value store in Node.js or use the TypeScript gRPC client with an existing cluster. Watch keys, coordinate writes with transactions and keep temporary entries alive with leases.

Node.js 22.15+ · [`etcd-typescript` on npm](https://www.npmjs.com/package/etcd-typescript) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/etcd-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/etcd-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

<a id="install"></a>

## Quick start

To [run a local member](#run-a-member), install Python and a C compiler for the native file lock. If you already have a cluster, install the package and [point the client at your endpoints](#use-the-client).

~~~sh
npm install etcd-typescript
~~~

## Run a member

Start a member with a fresh data directory. It listens on port `2379` for clients and `2380` for peers.

~~~sh
npx etcd --data-dir ./data/default
~~~

## Use the client

Leave the member running and save this as `message.mjs` in the same project. The client writes and reads a message, then tries to create `/app/version` in a transaction.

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

In a second terminal, run `node message.mjs` twice. Both runs print `hello`. With a fresh data directory, the first transaction creates `/app/version` and prints `true`. The next finds the key already in place and prints `false`.

Press Ctrl+C in the server terminal to stop the member.

## Command line

Run `npx etcd --help` to see available options. Run `npx etcd --version` to check the installed version.

Use `--data-dir` to give each member its own storage. Check the listen and advertise options together so clients receive an address they can reach.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `etcd`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

From the repository root, install this checkout in a temporary project. The installed `etcd` command reports its compatibility version.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/etcd" --version
```

## Guides

[Client API](docs/client.md) · [Embed a server](https://github.com/Lakehouse-Typescript/etcd-typescript/blob/main/GUIDE.md#embed-the-server) · [Cluster operations](docs/server.md) · [Build from source](https://github.com/Lakehouse-Typescript/etcd-typescript/blob/main/GUIDE.md#build)
