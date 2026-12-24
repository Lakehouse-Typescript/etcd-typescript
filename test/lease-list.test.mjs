import assert from "node:assert/strict";
import test from "node:test";
import * as grpc from "@grpc/grpc-js";
import { EtcdClient } from "../dist/index.js";
import { native, reference } from "./support.mjs";

async function checkLeaseListings(instance) {
  const client = instance.client;
  await client.auth.addUser("root", "root-password");
  await client.auth.grantRole("root", "root");
  await client.auth.addUser("reader", "reader-password");
  await client.auth.addRole("reader-role");
  await client.auth.grantPermission("reader-role", { permType: "READ", key: Buffer.from("/visible") });
  await client.auth.grantRole("reader", "reader-role");
  await client.grantLease(60, "101");
  await client.grantLease(60, "102");
  await client.grantLease(60, "103");
  await client.put("/visible", "one", { lease: "101" });
  await client.put("/private", "two", { lease: "102" });
  await client.auth.enable();

  const root = new EtcdClient({ endpoints: [instance.endpoint], username: "root", password: "root-password" });
  const reader = new EtcdClient({ endpoints: [instance.endpoint], username: "reader", password: "reader-password" });
  const ids = async (c) => (await c.listLeases()).leases.map((lease) => lease.ID).sort();
  try {
    assert.deepEqual(await ids(root), ["101", "102", "103"]);
    await assert.rejects(ids(reader), { status: grpc.status.PERMISSION_DENIED });
    await root.delete("/private");
    assert.deepEqual(await ids(reader), ["101", "102", "103"]);
    await root.revokeLease("102");
    assert.deepEqual(await ids(reader), ["101", "103"]);
  } finally {
    reader.close();
    root.close();
  }
}

test("lease listings respect read permissions", { timeout: 30000 }, async () => {
  const instance = await native({ bcryptCost: 4 });
  try { await checkLeaseListings(instance); }
  finally { await instance.close(); }
});

test("lease listing permissions match upstream", {
  timeout: 45000, skip: !process.env.ETCD_REFERENCE_BINARY,
}, async () => {
  const instance = await reference({ bcryptCost: 4 });
  try { await checkLeaseListings(instance); }
  finally { await instance.close(); }
});
