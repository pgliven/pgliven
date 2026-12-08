import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import net from "node:net";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import test from "node:test";

import { createPGLivenClient } from "@pgliven/client";
import { encryptTicket, parseTicketKeys } from "@pgliven/core";
import { createPGLiven as createPgAdapter } from "@pgliven/pg";
import {
  bigint,
  boolean,
  customType,
  integer,
  jsonb,
  numeric,
  pgTable,
  primaryKey,
  text,
  timestamp,
  uuid,
} from "drizzle-orm/pg-core";
import { asc, eq, relations, sql } from "drizzle-orm";
import { drizzle } from "drizzle-orm/node-postgres";
import { drizzle as drizzlePostgresJs } from "drizzle-orm/postgres-js";
import pg from "pg";
import postgres from "postgres";

import {
  assertSupportedDrizzleQuery,
  createPGLiven,
  extractDrizzleColumns,
  wrapDrizzleDb,
} from "../dist/index.js";

const __dirname = dirname(fileURLToPath(import.meta.url));
const repoRoot = resolve(__dirname, "../../..");
const pglivenBin = resolve(repoRoot, "server/target/debug/pgliven");
const DB_URL =
  process.env.DATABASE_URL ?? "postgres://postgres:pgliven@localhost:54329/pgliven";
const TICKET_KEYS = "k1:e2e-integration-ticket-secret-key-32bytes!!";
const ADMIN_SECRET = "e2e-integration-admin-secret-key-32bytes!!!";

const sdkOrgs = pgTable("sdk_e2e_orgs", {
  id: text("id").primaryKey(),
  name: text("name").notNull(),
});

const sdkTasks = pgTable("sdk_e2e_tasks", {
  id: integer("id").primaryKey(),
  orgId: text("org_id").notNull(),
  extUuid: uuid("ext_uuid").notNull(),
  title: text("title").notNull(),
  done: boolean("done").notNull(),
  bigCount: bigint("big_count", { mode: "bigint" }).notNull(),
  price: numeric("price", { precision: 10, scale: 2 }).notNull(),
  tags: text("tags").array().notNull(),
  meta: jsonb("meta"),
  createdAt: timestamp("created_at", { withTimezone: true, mode: "date" }).notNull(),
});

const sdkOrgsRelations = relations(sdkOrgs, ({ many }) => ({
  tasks: many(sdkTasks),
}));

const sdkTasksRelations = relations(sdkTasks, ({ one }) => ({
  org: one(sdkOrgs, { fields: [sdkTasks.orgId], references: [sdkOrgs.id] }),
}));

test("extractDrizzleColumns handles flat, joined, and relational db.query.* queries", () => {
  const mockDb = drizzle.mock({
    schema: { sdkOrgs, sdkTasks, sdkOrgsRelations, sdkTasksRelations },
  });

  const flat = mockDb.select().from(sdkTasks);
  const flatMeta = extractDrizzleColumns(flat);
  assert.deepEqual(
    flatMeta.columns.map((c) => c.path.join(".")),
    ["id", "orgId", "extUuid", "title", "done", "bigCount", "price", "tags", "meta", "createdAt"],
  );
  assert.deepEqual(flatMeta.autoPkIndices, [0]);
  assert.equal(flatMeta.columns[5].jsMode, "bigint");
  assert.equal(flatMeta.columns[9].jsMode, "date");

  const joined = mockDb
    .select()
    .from(sdkTasks)
    .innerJoin(sdkOrgs, eq(sdkTasks.orgId, sdkOrgs.id));
  const joinMeta = extractDrizzleColumns(joined);
  assert.deepEqual(joinMeta.autoPkIndices, [0, 10]);
  assert.deepEqual(joinMeta.columns[0].path, ["sdk_e2e_tasks", "id"]);
  assert.deepEqual(joinMeta.columns[10].path, ["sdk_e2e_orgs", "id"]);

  // Composite primaryKey({ columns }), Table expansion in select({ task, org }),
  // LEFT JOIN nullableGroup, naive timestamp UTC mode, bigint number mode, and mapWith(Number)!
  const kvTable = pgTable(
    "sdk_kv",
    {
      k1: text("k1").notNull(),
      k2: text("k2").notNull(),
      naiveTs: timestamp("naive_ts").notNull(),
      numBig: bigint("num_big", { mode: "number" }).notNull(),
    },
    (t) => [primaryKey({ columns: [t.k1, t.k2] })],
  );
  const kvMeta = extractDrizzleColumns(mockDb.select().from(kvTable));
  assert.deepEqual(kvMeta.autoPkIndices, [0, 1]);
  assert.equal(kvMeta.columns[2].jsMode, "date_utc");
  assert.equal(kvMeta.columns[3].jsMode, "number");

  const objJoin = mockDb
    .select({ task: sdkTasks, org: sdkOrgs, cnt: sql`count(*)`.mapWith(Number) })
    .from(sdkTasks)
    .leftJoin(sdkOrgs, eq(sdkTasks.orgId, sdkOrgs.id));
  const objMeta = extractDrizzleColumns(objJoin);
  assert.deepEqual(objMeta.columns[0].path, ["task", "id"]);
  assert.equal(objMeta.columns[0].nullableGroup, undefined);
  assert.deepEqual(objMeta.columns[10].path, ["org", "id"]);
  assert.equal(objMeta.columns[10].nullableGroup, "org");
  assert.equal(objMeta.columns[12].jsMode, "number");

  // Unsupported customType throws cleanly instead of silently returning wrong runtime shape
  const customCents = customType({
    dataType: () => "numeric",
    fromDriver: (v) => Number(v) * 100,
  });
  const customTbl = pgTable("sdk_custom", { id: integer("id").primaryKey(), amt: customCents("amt") });
  assert.throws(() => extractDrizzleColumns(mockDb.select().from(customTbl)), /customType/i);

  // Relational db.query.*.findMany() & findFirst() are supported and extract nested relation metadata
  const relMany = mockDb.query.sdkOrgs.findMany({ with: { tasks: true } });
  assertSupportedDrizzleQuery(relMany);
  const relManyMeta = extractDrizzleColumns(relMany);
  assert.deepEqual(relManyMeta.autoPkIndices, [0]);
  assert.equal(relManyMeta.columns[2].path.join("."), "tasks");
  assert.equal(relManyMeta.columns[2].relation?.mode, "many");
  assert.equal(relManyMeta.columns[2].relation?.columns[9].jsMode, "date");

  const relFirst = mockDb.query.sdkTasks.findFirst({ with: { org: true } });
  assertSupportedDrizzleQuery(relFirst);
  const relFirstMeta = extractDrizzleColumns(relFirst);
  assert.deepEqual(relFirstMeta.autoPkIndices, [0]);
  assert.equal(relFirstMeta.columns[10].path.join("."), "org");
  assert.equal(relFirstMeta.columns[10].relation?.mode, "one");

  // Non-query objects without toSQL still throw cleanly
  assert.throws(() => assertSupportedDrizzleQuery({}), /toSQL/i);
});

test("wrapDrizzleDb pokes on write & commit, never on rollback", async () => {
  let pokes = 0;
  const fakeServer = {
    url: "http://127.0.0.1:4400",
    async createTicket() { return ""; },
    async verifyTicket() { throw new Error("unused"); },
    async renew() { return ""; },
    async poke() { pokes++; },
    async revoke() {},
  };

  const fakeDb = {
    insert() {
      return {
        values() {
          return Promise.resolve([{ id: 1 }]);
        },
      };
    },
    async transaction(fn) {
      return fn({ insert: fakeDb.insert });
    },
  };

  const wrapped = wrapDrizzleDb(fakeServer, fakeDb);
  await wrapped.insert().values();
  assert.equal(pokes, 1);

  await wrapped.transaction(async (tx) => {
    await tx.insert().values();
    assert.equal(pokes, 1, "must not poke mid-transaction");
  });
  assert.equal(pokes, 2, "must poke once after commit");

  await assert.rejects(
    wrapped.transaction(async () => {
      throw new Error("abort");
    }),
  );
  assert.equal(pokes, 2, "must not poke on rolled-back transaction");
});

function getFreePort() {
  return new Promise((resolvePort, reject) => {
    const srv = net.createServer();
    srv.unref();
    srv.on("error", reject);
    srv.listen(0, "127.0.0.1", () => {
      const addr = srv.address();
      const port = typeof addr === "object" && addr ? addr.port : 0;
      srv.close(() => resolvePort(port));
    });
  });
}

async function stopServer(proc) {
  if (!proc || proc.exitCode !== null || proc.signalCode !== null) return;
  proc.kill("SIGTERM");
  await new Promise((resolveExit) => {
    const timer = setTimeout(() => {
      if (proc.exitCode === null && proc.signalCode === null) {
        proc.kill("SIGKILL");
      }
      resolveExit();
    }, 2000);
    proc.once("exit", () => {
      clearTimeout(timer);
      resolveExit();
    });
  });
}

async function waitForHealth(baseUrl, { serverProc, getStderr, timeoutMs = 10000 } = {}) {
  const deadline = Date.now() + timeoutMs;
  let lastStatus = "no response";
  while (Date.now() < deadline) {
    if (serverProc && (serverProc.exitCode !== null || serverProc.signalCode !== null)) {
      const stderr = getStderr?.() ?? "";
      throw new Error(
        `PGLiven server exited early (code=${serverProc.exitCode} signal=${serverProc.signalCode}) at ${baseUrl}\n${stderr}`,
      );
    }
    try {
      const res = await fetch(`${baseUrl}/health`);
      if (res.ok) return;
      lastStatus = `HTTP ${res.status}: ${await res.text()}`;
    } catch (err) {
      lastStatus = err instanceof Error ? err.message : String(err);
    }
    await new Promise((r) => setTimeout(r, 80));
  }
  const stderr = getStderr?.() ?? "";
  throw new Error(
    `PGLiven server did not become healthy at ${baseUrl} (last=${lastStatus})\n${stderr}`,
  );
}

function waitForCondition(pred, timeoutMs = 4000, label = "condition") {
  return new Promise((resolvePromise, reject) => {
    const start = Date.now();
    const tick = setInterval(() => {
      if (pred()) {
        clearInterval(tick);
        resolvePromise();
      } else if (Date.now() - start > timeoutMs) {
        clearInterval(tick);
        reject(new Error(`Timed out waiting for ${label}`));
      }
    }, 15);
  });
}

test("end-to-end: @pgliven/drizzle + @pgliven/pg + @pgliven/client against live Rust server & Postgres 18", async () => {
  const pool = new pg.Pool({ connectionString: DB_URL });
  const port = await getFreePort();
  const serverUrl = `http://127.0.0.1:${port}`;
  let serverProc = null;
  let wsClient = null;

  try {
    // 1. Seed schema in live Postgres 18
    await pool.query(`
      DROP TABLE IF EXISTS sdk_e2e_tasks CASCADE;
      DROP TABLE IF EXISTS sdk_e2e_orgs CASCADE;
      CREATE TABLE sdk_e2e_orgs (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL
      );
      CREATE TABLE sdk_e2e_tasks (
        id INT PRIMARY KEY,
        org_id TEXT NOT NULL REFERENCES sdk_e2e_orgs(id),
        ext_uuid UUID NOT NULL,
        title TEXT NOT NULL,
        done BOOLEAN NOT NULL DEFAULT FALSE,
        big_count BIGINT NOT NULL,
        price NUMERIC(10, 2) NOT NULL,
        tags TEXT[] NOT NULL,
        meta JSONB,
        created_at TIMESTAMPTZ NOT NULL
      );
      INSERT INTO sdk_e2e_orgs VALUES ('acme', 'Acme Corp'), ('beta', 'Beta Inc');
      INSERT INTO sdk_e2e_tasks VALUES
        (1, 'acme', '550e8400-e29b-41d4-a716-446655440000', 'Initial task', false, 9007199254740993, 19.50, ARRAY['v1','live'], '{"k":1}'::jsonb, '2026-11-27T03:45:12.123456Z'),
        (2, 'beta', '660e8400-e29b-41d4-a716-446655440000', 'Beta task', true, 42, 5.00, ARRAY['other'], NULL, '2026-11-27T04:00:00.000000Z');
      DROP TABLE IF EXISTS sdk_e2e_params CASCADE;
      CREATE TABLE sdk_e2e_params (
        id INT PRIMARY KEY,
        payload BYTEA NOT NULL,
        ts TIMESTAMP NOT NULL
      );
      INSERT INTO sdk_e2e_params VALUES (1, '\\xdeadbeef', '2026-11-27 12:00:00');
    `);

    // 2. Spawn the real compiled Rust `pgliven` server!
    serverProc = spawn(pglivenBin, ["serve"], {
      env: {
        ...process.env,
        DATABASE_URL: DB_URL,
        PGLIVEN_PORT: String(port),
        PGLIVEN_TICKET_KEYS: TICKET_KEYS,
        PGLIVEN_ADMIN_SECRET: ADMIN_SECRET,
        PGLIVEN_INSTALL_MODE: "boot",
        PGLIVEN_TABLES: "sdk_e2e_orgs,sdk_e2e_tasks,sdk_e2e_params",
        PGLIVEN_POLL_INTERVAL_MS: "500",
        PGLIVEN_DEBOUNCE_MS: "0",
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stderrBuf = "";
    serverProc.stderr.on("data", (d) => {
      stderrBuf += d.toString();
    });

    await waitForHealth(serverUrl, { serverProc, getStderr: () => stderrBuf });

    // 3. Run SSR Drizzle query via `@pgliven/drizzle`
    const rawDb = drizzle(pool);
    const pgliven = createPGLiven({
      url: serverUrl,
      ticketKeys: TICKET_KEYS,
      adminSecret: ADMIN_SECRET,
      pool,
    });
    const db = pgliven.wrap(rawDb);

    const ssrEnvelope = await pgliven.query(
      rawDb
        .select()
        .from(sdkTasks)
        .where(eq(sdkTasks.orgId, "acme"))
        .orderBy(asc(sdkTasks.id)),
      { tags: ["org:acme"] },
    );

    assert.equal(ssrEnvelope.data.length, 1);
    assert.equal(ssrEnvelope.data[0].id, 1);
    assert.equal(ssrEnvelope.data[0].title, "Initial task");
    assert.equal(ssrEnvelope.data[0].bigCount, 9007199254740993n);
    assert.equal(ssrEnvelope.data[0].price, "19.50");
    assert.deepEqual(ssrEnvelope.data[0].tags, ["v1", "live"]);
    assert.ok(ssrEnvelope.data[0].createdAt instanceof Date);
    assert.deepEqual(ssrEnvelope.pk, [0]);

    // 4. Subscribe with `@pgliven/client` and verify SSR hash matches Rust byte-for-byte!
    // We also intercept WebSocket messages to confirm the Rust server replied `subscribed` (0 rows!)
    let firstServerReplyType = null;
    const OrigWS = globalThis.WebSocket;
    class SpyWebSocket extends OrigWS {
      constructor(url, protocols) {
        super(url, protocols);
        this.addEventListener("message", (ev) => {
          const parsed = JSON.parse(String(ev.data));
          if (parsed.type === "subscribed" || parsed.type === "snapshot") {
            if (!firstServerReplyType) firstServerReplyType = parsed.type;
          }
        });
      }
    }

    wsClient = createPGLivenClient({
      url: serverUrl,
      WebSocket: SpyWebSocket,
      visibilityPauseMs: 0,
      renewIntervalMs: 0,
    });

    const sub = wsClient.subscribe(ssrEnvelope);
    await waitForCondition(() => sub.getStatus() === "live", 3000, "initial live status");
    assert.equal(
      firstServerReplyType,
      "subscribed",
      `Node SSR canonical hash must match Rust byte-for-byte! stderr=${stderrBuf}`,
    );

    // 5. Mutate via wrapped Drizzle `db.insert()` -> live patch arrives automatically!
    await db.insert(sdkTasks).values({
      id: 0, // head-insert!
      orgId: "acme",
      extUuid: "770e8400-e29b-41d4-a716-446655440000",
      title: "Head inserted",
      done: false,
      bigCount: 123n,
      price: "1.25",
      tags: ["new"],
      meta: { head: true },
      createdAt: new Date("2026-11-27T05:00:00.000Z"),
    });

    await waitForCondition(
      () => sub.getData().length === 2 && sub.getData()[0].id === 0,
      3000,
      "head-insert live patch",
    );
    assert.equal(sub.getData()[0].title, "Head inserted");
    assert.equal(sub.getData()[0].bigCount, 123n);
    assert.equal(sub.getData()[1].id, 1);

    // 6. Drizzle `db.transaction()` commit pushes update; rolled-back tx does NOT!
    await assert.rejects(
      db.transaction(async (tx) => {
        await tx
          .update(sdkTasks)
          .set({ title: "SHOULD ROLLBACK" })
          .where(eq(sdkTasks.id, 1));
        throw new Error("force rollback");
      }),
    );

    await db.transaction(async (tx) => {
      await tx
        .update(sdkTasks)
        .set({ title: "Committed via tx", done: true })
        .where(eq(sdkTasks.id, 1));
    });

    await waitForCondition(
      () => sub.getData().find((r) => r.id === 1)?.title === "Committed via tx",
      3000,
      "tx commit live patch",
    );
    assert.equal(sub.getData().find((r) => r.id === 1)?.done, true);

    // 7. Raw `@pgliven/pg` query + live delete works on the exact same shared WebSocket!
    const pgLiven = createPgAdapter({
      url: serverUrl,
      ticketKeys: TICKET_KEYS,
      adminSecret: ADMIN_SECRET,
      pool,
    });
    const pgEnv = await pgLiven.query(
      "SELECT id, title FROM sdk_e2e_tasks WHERE org_id = $1 ORDER BY id",
      ["acme"],
      { pk: ["id"], tags: ["org:acme"] },
    );
    const pgSub = wsClient.subscribe(pgEnv);
    await waitForCondition(() => pgSub.getStatus() === "live", 3000, "pgSub live");

    await db.delete(sdkTasks).where(eq(sdkTasks.id, 0));
    await waitForCondition(
      () => pgSub.getData().length === 1 && sub.getData().length === 1,
      3000,
      "delete patch on both subs",
    );

    // 8. Durable revocation immediately evicts active subscriptions AND renewed token CANNOT bypass it!
    const oldToken = ssrEnvelope.liveToken;
    await pgliven.revoke(["org:acme"]);
    await waitForCondition(
      () => sub.getStatus() === "revoked" && pgSub.getStatus() === "revoked",
      3000,
      "revoked eviction",
    );

    const renewedAfterRevoke = await pgliven.renew(oldToken);
    const bypassSub = wsClient.subscribe({ ...ssrEnvelope, liveToken: renewedAfterRevoke });
    await waitForCondition(
      () => bypassSub.getStatus() === "revoked",
      3000,
      "renewed ticket after revoke must STILL be rejected with REVOKED",
    );

    // 9. Multi-statement SQL cannot escape READ ONLY in executeCanonicalQuery (extended protocol)!
    await assert.rejects(
      pgLiven.query("SELECT 1; COMMIT; UPDATE sdk_e2e_tasks SET title = 'ESCAPED' WHERE id = 1", []),
    );
    const checkRow = await pool.query("SELECT title FROM sdk_e2e_tasks WHERE id = 1");
    assert.notEqual(checkRow.rows[0].title, "ESCAPED");

    // 10. Binary bytea Buffer param + Date param on naive timestamp work identically on SSR & live Rust!
    const bufEnv = await pgLiven.query(
      "SELECT id, payload, ts FROM sdk_e2e_params WHERE payload = $1 AND ts = $2",
      [Buffer.from([0xde, 0xad, 0xbe, 0xef]), new Date("2026-11-27T12:00:00.000Z")],
      { pk: ["id"], tags: ["params"] },
    );
    assert.equal(bufEnv.data.length, 1);
    assert.equal(bufEnv.data[0].id, 1);
    const bufSub = wsClient.subscribe(bufEnv);
    await waitForCondition(() => bufSub.getStatus() === "live", 3000, "bufSub live with bytea + Date params");
    assert.equal(bufSub.getData().length, 1);
    assert.equal(bufSub.getData()[0].id, 1);
    bufSub.unsubscribe();

    // 11. Server restart A -> B -> A forces fresh snapshot (never stuck on stale B)!
    const restartEnv = await pgLiven.query(
      "SELECT id, title FROM sdk_e2e_tasks WHERE org_id = $1 ORDER BY id",
      ["beta"],
      { pk: ["id"], tags: ["restart"] },
    );
    assert.equal(restartEnv.data[0].title, "Beta task");
    const restartSub = wsClient.subscribe(restartEnv);
    await waitForCondition(() => restartSub.getStatus() === "live", 3000, "restartSub live");

    await pool.query("UPDATE sdk_e2e_tasks SET title = 'Beta B' WHERE id = 2");
    await pgliven.poke();
    await waitForCondition(
      () => restartSub.getData()[0]?.title === "Beta B",
      3000,
      "restartSub patched to B",
    );

    // Kill server, revert DB row back to original SSR value 'Beta task', and restart server on same port!
    await stopServer(serverProc);
    await pool.query("UPDATE sdk_e2e_tasks SET title = 'Beta task' WHERE id = 2");

    serverProc = spawn(pglivenBin, ["serve"], {
      env: {
        ...process.env,
        DATABASE_URL: DB_URL,
        PGLIVEN_PORT: String(port),
        PGLIVEN_TICKET_KEYS: TICKET_KEYS,
        PGLIVEN_ADMIN_SECRET: ADMIN_SECRET,
        PGLIVEN_INSTALL_MODE: "boot",
        PGLIVEN_TABLES: "sdk_e2e_orgs,sdk_e2e_tasks,sdk_e2e_params",
        PGLIVEN_POLL_INTERVAL_MS: "500",
        PGLIVEN_DEBOUNCE_MS: "0",
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let restartStderr = "";
    serverProc.stderr.on("data", (d) => {
      restartStderr += d.toString();
    });
    await waitForHealth(serverUrl, { serverProc, getStderr: () => restartStderr });
    await waitForCondition(
      () => restartSub.getData()[0]?.title === "Beta task",
      5000,
      "restartSub must receive fresh snapshot reverting B -> A after server restart",
    );

    // 12. Expired ticket on initial subscribe returns EXPIRED and automatically triggers renewToken!
    let renewCalled = 0;
    const nowUnix = Math.floor(Date.now() / 1000);
    const { primaryKid, keys } = parseTicketKeys(TICKET_KEYS);
    const expiredTok = await encryptTicket(
      {
        sql: "SELECT id, title FROM sdk_e2e_tasks WHERE org_id = $1 ORDER BY id",
        params: ["beta"],
        pk: ["0"],
        tags: ["exp"],
        iat: nowUnix - 65,
        exp: nowUnix - 5, // expired 5s ago (within 300s grace window!)
      },
      primaryKid,
      keys.get(primaryKid),
    );
    const expClient = createPGLivenClient({
      url: serverUrl,
      visibilityPauseMs: 0,
      renewIntervalMs: 0,
      renewToken: async (old) => {
        renewCalled++;
        return pgliven.renew(old);
      },
    });
    const expSub = expClient.subscribe({ ...restartEnv, liveToken: expiredTok });
    await waitForCondition(() => expSub.getStatus() === "live", 3000, "expSub auto-renewed to live");
    assert.equal(renewCalled, 1, "EXPIRED error on connect must automatically call renewToken");
    expClient.close();

    await pool.query("DROP TABLE IF EXISTS sdk_e2e_params CASCADE");
  } finally {
    wsClient?.close();
    await stopServer(serverProc);
    await pool
      .query("DROP TABLE IF EXISTS sdk_e2e_tasks, sdk_e2e_orgs CASCADE")
      .catch(() => {});
    await pool.end();
  }
});

test("end-to-end: db.query.* relational queries + postgres.js + single PGLIVEN_SECRET + auto triggers", async () => {
  const pgSql = postgres(DB_URL, { max: 4 });
  const port = await getFreePort();
  const serverUrl = `http://127.0.0.1:${port}`;
  const masterSecret = "e2e-single-master-secret-at-least-32-bytes!!";
  let serverProc = null;
  let wsClient = null;

  try {
    await pgSql.unsafe(`
      DROP TABLE IF EXISTS sdk_e2e_tasks, sdk_e2e_orgs CASCADE;
      CREATE TABLE sdk_e2e_orgs (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL
      );
      CREATE TABLE sdk_e2e_tasks (
        id INT PRIMARY KEY,
        org_id TEXT NOT NULL REFERENCES sdk_e2e_orgs(id) ON DELETE CASCADE,
        ext_uuid UUID NOT NULL,
        title TEXT NOT NULL,
        done BOOLEAN NOT NULL DEFAULT FALSE,
        big_count BIGINT NOT NULL,
        price NUMERIC(10, 2) NOT NULL,
        tags TEXT[] NOT NULL,
        meta JSONB,
        created_at TIMESTAMPTZ NOT NULL
      );
      INSERT INTO sdk_e2e_orgs (id, name) VALUES ('acme', 'Acme Corp');
      INSERT INTO sdk_e2e_tasks (id, org_id, ext_uuid, title, done, big_count, price, tags, meta, created_at) VALUES
        (1, 'acme', '550e8400-e29b-41d4-a716-446655440000', 'Initial task', false, 9007199254740993, 19.95, ARRAY['v2'], '{"ok":true}'::jsonb, '2026-12-07T10:00:00.123456Z');
    `);

    // Boot server in PRODUCTION mode with ONLY DATABASE_URL + PGLIVEN_SECRET (no PGLIVEN_TABLES!)
    // Also set global PGLIVEN_MAX_QUERY_ROWS=1 to prove per-query `{ maxQueryRows }` overrides it cleanly!
    serverProc = spawn(pglivenBin, ["serve"], {
      env: {
        ...process.env,
        DATABASE_URL: DB_URL,
        PGLIVEN_PORT: String(port),
        PGLIVEN_SECRET: masterSecret,
        PGLIVEN_MAX_QUERY_ROWS: "1",
        PGLIVEN_POLL_INTERVAL_MS: "30000",
        PGLIVEN_DEBOUNCE_MS: "0",
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stderrBuf = "";
    serverProc.stderr.on("data", (d) => {
      stderrBuf += d.toString();
    });
    await waitForHealth(serverUrl, { serverProc, getStderr: () => stderrBuf });

    const schema = { sdkOrgs, sdkTasks, sdkOrgsRelations, sdkTasksRelations };
    const rawPgJsDb = drizzlePostgresJs(pgSql, { schema });
    const pgliven = createPGLiven({
      pool: pgSql,
      url: serverUrl,
      secret: masterSecret,
    });
    const db = pgliven.wrap(rawPgJsDb);

    // 1. Drizzle db.query.*.findMany({ with: { tasks: true } }) over postgres.js!
    const orgsEnv = await pgliven.query(
      rawPgJsDb.query.sdkOrgs.findMany({
        with: { tasks: true },
      }),
    );
    assert.equal(orgsEnv.url, serverUrl);
    assert.equal(orgsEnv.data.length, 1);
    assert.equal(orgsEnv.data[0].id, "acme");
    assert.equal(orgsEnv.data[0].name, "Acme Corp");
    assert.equal(orgsEnv.data[0].tasks.length, 1);
    assert.equal(orgsEnv.data[0].tasks[0].title, "Initial task");
    assert.ok(orgsEnv.data[0].tasks[0].createdAt instanceof Date);

    // 2. Drizzle db.query.*.findFirst({ with: { org: true } }) over postgres.js!
    const firstTaskEnv = await pgliven.query(
      rawPgJsDb.query.sdkTasks.findFirst({
        where: eq(sdkTasks.id, 1),
        with: { org: true },
      }),
    );
    assert.equal(firstTaskEnv.data.length, 1);
    assert.equal(firstTaskEnv.data[0].org?.name, "Acme Corp");

    // 3. Subscribe live via WebSocket (auto-installs triggers on sdk_e2e_orgs & sdk_e2e_tasks!)
    wsClient = createPGLivenClient({
      url: orgsEnv.url,
      visibilityPauseMs: 0,
      renewIntervalMs: 0,
    });
    const orgsSub = wsClient.subscribe(orgsEnv);
    const firstSub = wsClient.subscribe(firstTaskEnv);
    await waitForCondition(() => orgsSub.getStatus() === "live", 4000, "orgsSub live");
    await waitForCondition(() => firstSub.getStatus() === "live", 4000, "firstSub live");

    // 4. Write via wrapped postgres.js Drizzle db -> live updates BOTH relational queries!
    await db.insert(sdkTasks).values({
      id: 2,
      orgId: "acme",
      extUuid: "660e8400-e29b-41d4-a716-446655440000",
      title: "Second live task",
      done: true,
      bigCount: 42n,
      price: "5.00",
      tags: ["live"],
      meta: null,
      createdAt: new Date("2026-12-07T12:00:00Z"),
    });
    await waitForCondition(
      () => orgsSub.getData()[0]?.tasks?.length === 2,
      4000,
      "orgsSub live nested tasks update",
    );
    const titles = orgsSub.getData()[0].tasks.map((t) => t.title).sort();
    assert.deepEqual(titles, ["Initial task", "Second live task"]);

    // 5. Updating parent org name via RAW SQL (bypassing `pgliven.wrap(db)` and NEVER calling `/poke`!)
    //    pushes live update in <1s even with PGLIVEN_POLL_INTERVAL_MS=30000 via gated `pg_notify`!
    await pgSql`UPDATE sdk_e2e_orgs SET name = ${"Acme Renamed"} WHERE id = ${"acme"}`;
    await waitForCondition(
      () => firstSub.getData()[0]?.org?.name === "Acme Renamed",
      2500,
      "firstSub live parent org rename via pg_notify without /poke",
    );

    // 6. Per-query `maxQueryRows` override: server global cap is 1, so default query on 2 rows fails
    //    with ROW_LIMIT_EXCEEDED while a query signed with `{ maxQueryRows: 10 }` goes live cleanly!
    const overrideEnv = await pgliven.query(
      rawPgJsDb.select({ id: sdkTasks.id, title: sdkTasks.title }).from(sdkTasks).orderBy(asc(sdkTasks.id)),
      { maxQueryRows: 10 },
    );
    assert.equal(overrideEnv.data.length, 2);
    const overrideSub = wsClient.subscribe(overrideEnv);
    await waitForCondition(() => overrideSub.getStatus() === "live", 4000, "overrideSub live with maxQueryRows=10");

    // Verify default cap (no max_rows in ticket) still rejects 2 rows on the Rust server!
    const defaultCapTok = await pgliven.server.createTicket({
      sql: 'select "id", "title" from "sdk_e2e_tasks" order by "id" asc',
      params: [],
      pk: ["0"],
      tags: ["cap-check"],
    });
    const capSub = wsClient.subscribe({ ...overrideEnv, liveToken: defaultCapTok });
    let capErr = null;
    capSub.onStatus((_st, err) => {
      if (err) capErr = err;
    });
    await waitForCondition(() => capErr !== null, 4000, "default cap ROW_LIMIT_EXCEEDED");
    assert.equal(capErr.code, "ROW_LIMIT_EXCEEDED");

    capSub.unsubscribe();
    overrideSub.unsubscribe();
    orgsSub.unsubscribe();
    firstSub.unsubscribe();
  } finally {
    wsClient?.close();
    await stopServer(serverProc);
    await pgSql
      .unsafe("DROP TABLE IF EXISTS sdk_e2e_tasks, sdk_e2e_orgs CASCADE")
      .catch(() => {});
    await pgSql.end();
  }
});
