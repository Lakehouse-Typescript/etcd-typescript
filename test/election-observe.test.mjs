import assert from "node:assert/strict";
import test from "node:test";
import { native, reference } from "./support.mjs";

async function checkElectionObservation(instance) {
  const client = instance.client;
  const first = await client.session(60), second = await client.session(60);
  const controller = new AbortController();
  const leader = client.election("/observe", first), successor = client.election("/observe", second);
  const observed = leader.observe({ signal: controller.signal, timeoutMs: 15000 });
  const value = async () => (await observed.next()).value.value.toString();
  try {
    const initial = value();
    await leader.campaign("one");
    assert.equal(await initial, "one");
    await leader.proclaim("two");
    await leader.proclaim("three");
    assert.equal(await value(), "two");
    assert.equal(await value(), "three");
    const campaign = successor.campaign("four");
    await leader.resign();
    await campaign;
    assert.equal(await value(), "four");
  } finally {
    controller.abort();
    await observed.return().catch(() => undefined);
    await Promise.all([first.close(), second.close()]);
  }
}

test("election observation preserves updates and leader changes", { timeout: 30000 }, async () => {
  const instance = await native();
  try { await checkElectionObservation(instance); }
  finally { await instance.close(); }
});

test("election observation matches upstream", {
  timeout: 45000, skip: !process.env.ETCD_REFERENCE_BINARY,
}, async () => {
  const instance = await reference();
  try { await checkElectionObservation(instance); }
  finally { await instance.close(); }
});
