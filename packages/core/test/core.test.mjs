import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { dirname, resolve } from "node:path";

import {
  applyPatchOpsToState,
  canonicalHashRows,
  createLiveEnvelope,
  createPGLivenServer,
  encodePgTextValue,
  formatParamForTicket,
  hydrateEnvelope,
  mapRowToObject,
  mapRowsToObjects,
  toLiveResponse,
  toWireEnvelope,
} from "../dist/index.js";

const __dirname = dirname(fileURLToPath(import.meta.url));
const vectorsPath = resolve(__dirname, "../../../test-vectors/canonical.json");

test("passes all shared golden canonical encoding vectors", () => {
  const raw = JSON.parse(readFileSync(vectorsPath, "utf8"));
  assert.ok(Array.isArray(raw.vectors) && raw.vectors.length >= 4);

  for (const vec of raw.vectors) {
    const actual = vec.pg_types.map((ty, idx) => encodePgTextValue(ty, vec.raw_text[idx]));
    assert.deepEqual(actual, vec.expected_json, `Vector '${vec.name}' mismatch`);
  }
});

test("encodes 1D Postgres arrays, non-UTC timestamptz, and formats bigint[] params", () => {
  assert.deepEqual(encodePgTextValue("_text", '{a,"b,c",NULL}'), ["a", "b,c", null]);
  assert.deepEqual(encodePgTextValue("_int4", "{1,2,NULL,42}"), [1, 2, null, 42]);
  assert.deepEqual(encodePgTextValue("_int8", "{9007199254740993}"), ["9007199254740993"]);
  assert.equal(
    encodePgTextValue("timestamptz", "2026-11-27 05:45:12.123456+02"),
    "2026-11-27T03:45:12.123456Z",
  );
  assert.equal(formatParamForTicket([1n, 9007199254740993n]), '{"1","9007199254740993"}');
  assert.equal(formatParamForTicket(Buffer.from([0xde, 0xad, 0xbe, 0xef])), "\\xdeadbeef");
});

test("canonicalHashRows is deterministic and matches Rust SHA-256 format", async () => {
  const h1 = await canonicalHashRows([
    [1, "9007199254740993", true],
    [2, "42", false],
  ]);
  const h2 = await canonicalHashRows([
    [1, "9007199254740993", true],
    [2, "42", false],
  ]);
  assert.equal(h1, h2);
  assert.equal(h1.length, 64);
});

test("ticket round-trip, orig_iat preservation, authorize guard, size cap, and safe waitUntil", async () => {
  const server = createPGLivenServer({
    url: "http://127.0.0.1:4400",
    ticketKeys: "k2:primary-secret-key-at-least-32-bytes!!,k1:rotated-old-key-at-least-32-bytes!!!!!",
    adminSecret: "test-admin-secret-at-least-32-bytes!!",
  });

  const tok = await server.createTicket({
    sql: "SELECT id, title FROM tasks WHERE org_id = $1",
    params: ["acme"],
    pk: ["id"],
    hash: "deadbeef",
    tags: ["org:acme"],
  });

  const decoded = await server.verifyTicket(tok);
  assert.ok(Number.isInteger(decoded.exp));

  // Renew preserves orig_iat and enforces authorize callback
  const renewed = await server.renew(tok, {
    ttlSecs: 600.9, // floored to integer!
    authorize: (p) => p.tags.includes("org:acme"),
  });
  const renewedDecoded = await server.verifyTicket(renewed);
  assert.equal(renewedDecoded.orig_iat, decoded.iat);
  assert.ok(Number.isInteger(renewedDecoded.exp));

  await assert.rejects(
    server.renew(tok, { authorize: () => false }),
    /unauthorized/i,
  );

  // Oversized ticket (> 56 KiB) rejected cleanly before poisoning WS frame limit
  await assert.rejects(
    server.createTicket({
      sql: `SELECT id FROM tasks WHERE id IN (${Array.from({ length: 12000 }, (_, i) => i).join(",")})`,
      params: [],
      pk: ["0"],
    }),
    /exceeds maximum safe WebSocket frame size/i,
  );

  // Reject renewal once session exceeds maxSessionAgeSecs so revocations can never be outlived!
  const shortSession = createPGLivenServer({
    url: "http://127.0.0.1:4400",
    ticketKeys: "k1:0123456789abcdef0123456789abcdef",
    adminSecret: "admin-secret-at-least-32-bytes-long!!",
    maxTtlSecs: 60,
    maxSessionAgeSecs: 60,
  });
  const expiredSessionTok = await shortSession.createTicket({
    sql: "SELECT id FROM t",
    params: [],
    pk: ["0"],
    origIat: Math.floor(Date.now() / 1000) - 120,
  });
  await assert.rejects(() => shortSession.renew(expiredSessionTok), /max age/i);

  // Throwing waitUntil (e.g. Next.js after() outside request scope) must not reject poke()
  await server.poke({
    waitUntil: () => {
      throw new Error("after() called outside request scope");
    },
    timeoutMs: 50,
  });
});

test("JSON-safe envelope, microsecond timestamptz PKs, LEFT JOIN null, and in-place unordered updates", async () => {
  const columns = [
    { index: 0, path: ["device"], pgType: "text" },
    { index: 1, path: ["ts"], pgType: "timestamptz", jsMode: "date" },
    { index: 2, path: ["big"], pgType: "int8", jsMode: "bigint" },
    { index: 3, path: ["naiveTs"], pgType: "timestamp", jsMode: "date_utc" },
    { index: 4, path: ["org", "id"], pgType: "text", nullableGroup: "org" },
    { index: 5, path: ["org", "name"], pgType: "text", nullableGroup: "org" },
  ];

  // Unmatched LEFT JOIN -> org is null, NOT { id: null, name: null }
  const mappedNullJoin = mapRowToObject(
    ["d1", "2026-11-27T12:00:00.123456Z", "9007199254740993", "2026-11-27T12:00:00.000000", null, null],
    columns,
  );
  assert.equal(mappedNullJoin.org, null);
  assert.equal(mappedNullJoin.big, 9007199254740993n);
  assert.equal(mappedNullJoin.naiveTs.toISOString(), "2026-11-27T12:00:00.000Z");

  // Envelope is a 100% plain object (React 19 RSC Flight-safe: no toJSON, all enumerable own props)
  const env = createLiveEnvelope({
    rows: [
      ["d1", "2026-11-27T12:00:00.123456Z", "1", "2026-11-27T12:00:00.000000", "o1", "Acme"],
      ["d2", "2026-11-27T12:00:00.654321Z", "2", "2026-11-27T12:00:00.000000", null, null],
    ],
    liveToken: "v1.k1.a.b.c",
    expiresAt: Date.now() + 900_000,
    columns,
    pk: [0, 1],
  });
  assert.equal("toJSON" in env, false, "RSC Flight rejects plain objects with toJSON()");
  assert.equal(Object.getPrototypeOf(env), Object.prototype);
  for (const name of Object.getOwnPropertyNames(env)) {
    assert.equal(
      Object.getOwnPropertyDescriptor(env, name)?.enumerable,
      true,
      `RSC Flight requires all own properties to be enumerable (${name})`,
    );
  }
  assert.equal(env.data[0].big, 1n);
  const res = toLiveResponse(env);
  assert.equal(res.headers.get("cache-control"), "no-store");
  const serialized = await res.json();
  assert.equal("data" in serialized, false, "toLiveResponse omits data for compact/BigInt-safe JSON");
  const roundTripped = hydrateEnvelope(serialized);
  assert.equal(roundTripped.data[0].big, 1n);
  assert.ok(roundTripped.data[0].ts instanceof Date);
  assert.equal(roundTripped.data[1].org, null);

  // Microsecond timestamptz PK DELETE + unordered IN-PLACE update preserve exact order & delete!
  const next = applyPatchOpsToState(
    { rows: roundTripped.rows, data: roundTripped.data },
    [
      {
        op: "upsert",
        key: ["d1", "2026-11-27T12:00:00.123456Z"],
        row: ["d1", "2026-11-27T12:00:00.123456Z", "99", "2026-11-27T12:00:00.000000", "o1", "Acme Updated"],
      },
    ],
    columns,
    [0, 1],
  );
  // d1 stayed at index 0 (in-place update, did NOT jump after d2!)
  assert.equal(next.data.length, 2);
  assert.equal(next.data[0].device, "d1");
  assert.equal(next.data[0].big, 99n);
  assert.equal(next.data[1].device, "d2");

  // Delete using exact microsecond key removes d1 cleanly!
  const afterDel = applyPatchOpsToState(
    next,
    [{ op: "delete", key: ["d1", "2026-11-27T12:00:00.123456Z"] }],
    columns,
    [0, 1],
  );
  assert.equal(afterDel.data.length, 1);
  assert.equal(afterDel.data[0].device, "d2");

  // Prototype pollution guard
  const safe = mapRowsToObjects([[1]], [{ index: 0, path: ["__proto__", "polluted"], pgType: "int4" }]);
  assert.equal(({}).polluted, undefined);
  assert.deepEqual(safe, [{}]);
});
