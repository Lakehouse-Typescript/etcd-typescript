# etcd clients, embedded servers and cluster operations

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md)

- [Embed the server](#embed-the-server)
- [Page a prefix at one revision](#page-a-prefix-at-one-revision)
- [Recover a compacted watch](#recover-a-compacted-watch)
- [Handle errors](#handle-errors)
- [Guides](#guides)
- [Build](#build)

## Embed the server

~~~ts
import { EtcdClient } from "etcd-typescript";
import { createEtcdServer } from "etcd-typescript/server";

const server = createEtcdServer({
  dataDir: "./data/embedded",
  listenClientUrls: ["http://127.0.0.1:0"],
  listenPeerUrls: ["http://127.0.0.1:0"],
});
await server.start();
try {
  await server.waitForReady();
  const client = new EtcdClient({ endpoints: server.clientUrls });
  try {
    await client.put("/app/message", "hello");
    console.log(await client.get("/app/message", { as: "text" }));
  } finally {
    client.close();
  }
} finally {
  await server.close();
}
~~~

With port 0 the system picks a free port, and `server.clientUrls` holds the resulting address. Leave out the URLs to use the default ports. `await using` closes servers, clients, sessions, locks, and elections at the end of a block.

## Page a prefix at one revision

Use the first response's revision for all subsequent pages. Appending a zero
byte to the last key advances past that exact key while retaining longer keys
that share its prefix.

```ts
import { prefixEnd, type EtcdClient } from "etcd-typescript";

async function* readPrefix(client: EtcdClient, prefix: Buffer) {
  const options = { rangeEnd: prefixEnd(prefix), sortOrder: "ASCEND", limit: 100 } as const;
  let page = await client.range(prefix, options);
  const revision = page.header.revision;
  for (;;) {
    yield* page.kvs;
    if (!page.more) return;
    const last = page.kvs.at(-1);
    if (!last) throw new Error("Expected a key before the next page");
    const next = Buffer.concat([last.key, Buffer.of(0)]);
    page = await client.range(next, { ...options, revision });
  }
}
```

For example, pass `Buffer.from("/jobs/")` as the prefix. If compaction removes
the saved revision, restart the scan with a fresh snapshot.

## Recover a compacted watch

Capture the prefix and its revision together. Replace the local snapshot on
each restart, including removals, then watch from the next revision. An
expired revision requires a fresh snapshot. Other errors go back to the caller.

```ts
import { CompactedError, type EtcdClient } from "etcd-typescript";

async function* follow(client: EtcdClient, prefix: string, signal: AbortSignal) {
  for (;;) {
    const snapshot = await client.range(prefix, { prefix: true, signal });
    yield { kind: "snapshot", entries: snapshot.kvs } as const;
    try {
      const startRevision = BigInt(snapshot.header.revision) + 1n;
      for await (const change of client.watch(prefix, { prefix: true, startRevision, signal })) {
        yield { kind: "change", change } as const;
      }
      return;
    } catch (error) {
      if (!(error instanceof CompactedError)) throw error;
    }
  }
}
```

## Handle errors

Import `EtcdError` and `isEtcdError` from `etcd-typescript` or
`etcd-typescript/errors`. Use `isEtcdError(error, 'NOT_FOUND')` to narrow a
caught value and its `code` in TypeScript. The guard checks the error class
and the exact code.

## Guides

- [Client API](docs/client.md)
- [Server and cluster operations](docs/server.md)
- [Protocol and storage compatibility](docs/compatibility.md)

The protocol definitions come from [etcd v3.7.0](https://github.com/etcd-io/etcd/tree/v3.7.0/api) and are distributed under the Apache License 2.0.

## Build

Requires Node.js 22.15 or later, Python, and a C compiler for the native file lock.

~~~sh
npm install
npm run build
npm test
~~~

### Check lease recovery

Start with a checkpointed lease, restart the member and renew the lease. The
fixtures check the saved lifetime across restart and verify that renewal
clears the previous checkpoint.

```sh
npm run build
node --test test/lease-checkpoint.test.mjs
```
