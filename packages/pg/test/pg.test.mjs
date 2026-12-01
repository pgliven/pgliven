import assert from "node:assert/strict";
import test from "node:test";

import { isWriteSql, resolvePkIndices, wrapPgPool } from "../dist/index.js";

test("isWriteSql classifies reads vs writes accurately", () => {
  assert.equal(isWriteSql("SELECT * FROM tasks"), false);
  assert.equal(isWriteSql("  -- comment\nSELECT id FROM tasks"), false);
  assert.equal(isWriteSql("INSERT INTO tasks VALUES (1)"), true);
  assert.equal(isWriteSql("/* note */ UPDATE tasks SET done = true"), true);
  assert.equal(isWriteSql("DELETE FROM tasks WHERE id = 1"), true);
  assert.equal(isWriteSql("WITH x AS (UPDATE tasks SET done = true RETURNING *) SELECT * FROM x"), true);
  assert.equal(isWriteSql("TRUNCATE tasks"), true);
});

test("resolvePkIndices maps names, dotted join paths, and indices", () => {
  const columns = [
    { index: 0, path: ["tasks", "id"], pgType: "int4" },
    { index: 1, path: ["tasks", "title"], pgType: "text" },
    { index: 2, path: ["orgs", "id"], pgType: "text" },
  ];
  const res = resolvePkIndices(["tasks.id", "orgs.id"], columns, ["id", "title", "id"]);
  assert.deepEqual(res.pkIndices, [0, 2]);
  assert.deepEqual(res.pkTicketSpec, ["0", "2"]);
});

test("wrapPgPool pokes on direct write, defers until COMMIT, and skips on ROLLBACK", async () => {
  let pokeCount = 0;
  const fakeServer = {
    url: "http://127.0.0.1:4400",
    async createTicket() { return ""; },
    async verifyTicket() { throw new Error("unused"); },
    async renew() { return ""; },
    async poke() { pokeCount++; },
    async revoke() {},
  };

  const fakeClient = {
    async query(_sql) { return { rows: [] }; },
    release() {},
  };
  const fakePool = {
    async query(_sql) { return { rows: [] }; },
    async connect() { return fakeClient; },
  };

  const wrapped = wrapPgPool(fakeServer, fakePool);

  await wrapped.query("SELECT 1");
  assert.equal(pokeCount, 0);

  await wrapped.query("INSERT INTO tasks VALUES (1)");
  assert.equal(pokeCount, 1);

  // Explicit transaction that commits -> pokes ONCE on COMMIT
  const c1 = await wrapped.connect();
  await c1.query("BEGIN");
  await c1.query("INSERT INTO tasks VALUES (2)");
  await c1.query("UPDATE tasks SET done = true WHERE id = 2");
  assert.equal(pokeCount, 1, "must not poke before COMMIT");
  await c1.query("COMMIT");
  assert.equal(pokeCount, 2, "must poke once after COMMIT");

  // Explicit transaction that rolls back -> 0 pokes!
  const c2 = await wrapped.connect();
  await c2.query("BEGIN");
  await c2.query("DELETE FROM tasks WHERE id = 2");
  await c2.query("ROLLBACK");
  assert.equal(pokeCount, 2, "must not poke after ROLLBACK");
});
