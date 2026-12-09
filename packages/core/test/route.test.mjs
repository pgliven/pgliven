import assert from "node:assert/strict";
import http from "node:http";
import test from "node:test";
import {
  createPGLivenServer,
  createRenewHandlers,
  MAX_RENEW_BODY_BYTES,
} from "../dist/index.js";

const SECRET = "test-master-secret-at-least-32-chars-0123456789";

function makeServer(extra = {}) {
  return createPGLivenServer({
    secret: SECRET,
    url: "http://127.0.0.1:4400",
    ...extra,
  });
}

async function mintSampleTicket(server, overrides = {}) {
  return server.createTicket({
    sql: "SELECT id, title FROM tasks WHERE org_id = $1",
    params: ["org_acme"],
    pk: ["id"],
    tags: ["org:org_acme", "user:u_1"],
    rls: { role: "app_user", claims: { "app.org_id": "org_acme" } },
    ttlSecs: 300,
    ...overrides,
  });
}

test("renewHandler (Web Fetch / Next.js App Router / Vite+) renews valid ticket with no-store", async () => {
  const server = makeServer();
  const token = await mintSampleTicket(server);
  const handler = server.renewHandler({
    authorize: ({ ticket, request }) => {
      assert.equal(request.headers.get("x-session"), "valid");
      return ticket.tags.includes("user:u_1");
    },
  });

  const req = new Request("https://app.example.com/api/pgliven/renew", {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "x-session": "valid",
    },
    body: JSON.stringify({ token }),
  });

  const res = await handler(req);
  assert.equal(res.status, 200);
  assert.equal(res.headers.get("cache-control"), "no-store");
  assert.match(res.headers.get("content-type") ?? "", /application\/json/);

  const json = await res.json();
  assert.equal(typeof json.liveToken, "string");
  assert.notEqual(json.liveToken, token);
  assert.equal(typeof json.expiresAt, "number");

  const verified = await server.verifyTicket(json.liveToken);
  assert.equal(verified.sql, "SELECT id, title FROM tasks WHERE org_id = $1");
  assert.deepEqual(verified.params, ["org_acme"]);
  assert.deepEqual(verified.tags, ["org:org_acme", "user:u_1"]);
});

test("renewHandler enforces method, payload validation, size cap, and auth/token errors", async () => {
  const server = makeServer();
  const token = await mintSampleTicket(server);
  const errors = [];
  const handler = server.renewHandler({
    authorize: ({ request }) => {
      const mode = request.headers.get("x-auth-mode");
      if (mode === "deny-bool") return false;
      if (mode === "deny-401") return { allow: false, status: 401, message: "Login required" };
      if (mode === "throw-response") throw new Response("nope", { status: 401 });
      if (mode === "throw-http-err") throw Object.assign(new Error("Kicked"), { status: 403 });
      if (mode === "throw-boom") throw new Error("secret db crash details");
      if (mode === "refresh-meta") {
        return {
          allow: true,
          rls: { role: "app_user", claims: { "app.org_id": "org_beta" } },
          tags: ["org:org_beta"],
          ttlSecs: 120,
        };
      }
      return true;
    },
    onError: (err, ctx) => errors.push({ err, stage: ctx.stage }),
  });

  // 405 Method Not Allowed
  const getRes = await handler(new Request("https://example.com/renew", { method: "GET" }));
  assert.equal(getRes.status, 405);
  assert.equal(getRes.headers.get("allow"), "POST");
  assert.equal(getRes.headers.get("cache-control"), "no-store");
  assert.equal((await getRes.json()).code, "METHOD_NOT_ALLOWED");

  // 400 malformed JSON
  const badJsonRes = await handler(
    new Request("https://example.com/renew", { method: "POST", body: "{not json" }),
  );
  assert.equal(badJsonRes.status, 400);
  assert.equal((await badJsonRes.json()).code, "INVALID_REQUEST");

  // 400 missing token
  const missingRes = await handler(
    new Request("https://example.com/renew", { method: "POST", body: JSON.stringify({}) }),
  );
  assert.equal(missingRes.status, 400);
  assert.equal((await missingRes.json()).code, "INVALID_REQUEST");

  // 413 oversized body
  const huge = JSON.stringify({ token: "x".repeat(MAX_RENEW_BODY_BYTES + 100) });
  const bigRes = await handler(
    new Request("https://example.com/renew", { method: "POST", body: huge }),
  );
  assert.equal(bigRes.status, 413);
  assert.equal((await bigRes.json()).code, "PAYLOAD_TOO_LARGE");

  // 401 invalid token
  const badTokRes = await handler(
    new Request("https://example.com/renew", {
      method: "POST",
      body: JSON.stringify({ token: "not-a-valid-ticket" }),
    }),
  );
  assert.equal(badTokRes.status, 401);
  assert.equal((await badTokRes.json()).code, "INVALID_TOKEN");

  // 403 authorize -> false
  const denyBoolRes = await handler(
    new Request("https://example.com/renew", {
      method: "POST",
      headers: { "x-auth-mode": "deny-bool" },
      body: JSON.stringify({ token }),
    }),
  );
  assert.equal(denyBoolRes.status, 403);
  assert.equal((await denyBoolRes.json()).code, "FORBIDDEN");

  // 401 authorize -> { allow: false, status: 401 }
  const deny401Res = await handler(
    new Request("https://example.com/renew", {
      method: "POST",
      headers: { "x-auth-mode": "deny-401" },
      body: JSON.stringify({ token }),
    }),
  );
  assert.equal(deny401Res.status, 401);
  const deny401Body = await deny401Res.json();
  assert.equal(deny401Body.code, "UNAUTHORIZED");
  assert.equal(deny401Body.error, "Login required");

  // 401 thrown Response
  const throwRespRes = await handler(
    new Request("https://example.com/renew", {
      method: "POST",
      headers: { "x-auth-mode": "throw-response" },
      body: JSON.stringify({ token }),
    }),
  );
  assert.equal(throwRespRes.status, 401);

  // 403 thrown HTTPException-like object
  const throwHttpRes = await handler(
    new Request("https://example.com/renew", {
      method: "POST",
      headers: { "x-auth-mode": "throw-http-err" },
      body: JSON.stringify({ token }),
    }),
  );
  assert.equal(throwHttpRes.status, 403);
  assert.equal((await throwHttpRes.json()).error, "Kicked");

  // 500 unexpected authorize error (does not leak internal details)
  const boomRes = await handler(
    new Request("https://example.com/renew", {
      method: "POST",
      headers: { "x-auth-mode": "throw-boom" },
      body: JSON.stringify({ token }),
    }),
  );
  assert.equal(boomRes.status, 500);
  const boomBody = await boomRes.json();
  assert.equal(boomBody.code, "INTERNAL_ERROR");
  assert.ok(!boomBody.error.includes("secret db crash"));
  assert.equal(errors.length, 1);
  assert.equal(errors[0].stage, "authorize");

  // Dynamic metadata refresh from authorize
  const refreshRes = await handler(
    new Request("https://example.com/renew", {
      method: "POST",
      headers: { "x-auth-mode": "refresh-meta" },
      body: JSON.stringify({ token }),
    }),
  );
  assert.equal(refreshRes.status, 200);
  const refreshed = await server.verifyTicket((await refreshRes.json()).liveToken);
  assert.deepEqual(refreshed.tags, ["org:org_beta"]);
  assert.deepEqual(refreshed.rls, { role: "app_user", claims: { "app.org_id": "org_beta" } });
});

test("renewHandler returns 500 (not 401) on unexpected renew errors", async () => {
  const brokenHandlers = createRenewHandlers({
    renewWithMeta: async () => {
      throw new Error("unexpected runtime failure");
    },
  });
  const stages = [];
  const handler = brokenHandlers({
    onError: (_err, ctx) => stages.push(ctx.stage),
  });
  const res = await handler(
    new Request("https://example.com/renew", {
      method: "POST",
      body: JSON.stringify({ token: "v1.abc.def" }),
    }),
  );
  assert.equal(res.status, 500);
  const body = await res.json();
  assert.equal(body.code, "INTERNAL_ERROR");
  assert.ok(!body.error.includes("unexpected runtime failure"));
  assert.deepEqual(stages, ["renew"]);
});

test("renewHandler.hono gives access to Hono context and preserves middleware headers via c.newResponse", async () => {
  const server = makeServer();
  const token = await mintSampleTicket(server);

  const honoHandler = server.renewHandler.hono({
    authorize: ({ ticket, request: c }) => {
      const user = c.get("user");
      if (!user) return { allow: false, status: 401 };
      return ticket.tags.includes(`user:${user.id}`);
    },
  });

  const makeMockHonoCtx = (user, bodyAlreadyRead = false) => {
    const raw = new Request("https://api.example.com/api/pgliven/renew", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ token }),
    });
    const parsed = { token };
    const ctx = {
      req: {
        raw,
        method: "POST",
        json: async () => parsed,
      },
      get: (key) => (key === "user" ? user : undefined),
      newResponse: (data, status, headers) =>
        new Response(data, {
          status,
          headers: { "x-hono-cors": "preserved", ...headers },
        }),
    };
    return { ctx, raw, bodyAlreadyRead };
  };

  // Authorized Hono request
  const { ctx } = makeMockHonoCtx({ id: "u_1" });
  const res = await honoHandler(ctx);
  assert.equal(res.status, 200);
  assert.equal(res.headers.get("x-hono-cors"), "preserved");
  assert.equal(res.headers.get("cache-control"), "no-store");
  assert.ok((await res.json()).liveToken);

  // Pre-consumed body fallback via c.req.json()
  const { ctx: consumedCtx, raw: consumedRaw } = makeMockHonoCtx({ id: "u_1" }, true);
  await consumedRaw.text(); // marks bodyUsed = true
  const res2 = await honoHandler(consumedCtx);
  assert.equal(res2.status, 200);

  // Unauthenticated Hono request
  const { ctx: anonCtx } = makeMockHonoCtx(null);
  const res3 = await honoHandler(anonCtx);
  assert.equal(res3.status, 401);
});

test("renewHandler.node works with both real Node http server streams and Express pre-parsed req.body", async () => {
  const server = makeServer();
  const token = await mintSampleTicket(server);

  const nodeHandler = server.renewHandler.node({
    authorize: ({ ticket }) => ticket.tags.includes("org:org_acme"),
  });

  // 1. Real Node http.createServer (raw stream, no body parser)
  const httpServer = http.createServer((req, res) => {
    void nodeHandler(req, res);
  });
  await new Promise((resolve) => httpServer.listen(0, "127.0.0.1", resolve));
  const { port } = httpServer.address();
  try {
    const res = await fetch(`http://127.0.0.1:${port}/api/pgliven/renew`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ token }),
    });
    assert.equal(res.status, 200);
    assert.equal(res.headers.get("cache-control"), "no-store");
    const json = await res.json();
    assert.ok(json.liveToken);
    assert.ok(json.expiresAt > Date.now());

    // Oversized stream rejected with 413
    const bigRes = await fetch(`http://127.0.0.1:${port}/api/pgliven/renew`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ token: "a".repeat(MAX_RENEW_BODY_BYTES + 1024) }),
    });
    assert.equal(bigRes.status, 413);
  } finally {
    await new Promise((resolve) => httpServer.close(resolve));
  }

  // 2. Express / Next.js Pages Router pre-parsed req.body
  const headers = {};
  let endedBody = "";
  const mockRes = {
    statusCode: 0,
    setHeader: (k, v) => {
      headers[k.toLowerCase()] = v;
    },
    end: (chunk) => {
      endedBody = chunk ?? "";
    },
  };
  await nodeHandler({ method: "POST", body: { token } }, mockRes);
  assert.equal(mockRes.statusCode, 200);
  assert.equal(headers["cache-control"], "no-store");
  assert.ok(JSON.parse(endedBody).liveToken);
});

test("renewHandler.fastify, renewHandler.event (SvelteKit/Astro/Remix), and renewHandler.custom work seamlessly", async () => {
  const server = makeServer();
  const token = await mintSampleTicket(server);

  // Fastify
  const fastifyHandler = server.renewHandler.fastify({
    authorize: ({ ticket }) => ticket.tags.includes("user:u_1"),
  });
  let fastifyStatus = 0;
  let fastifyHeaders = {};
  let fastifyPayload;
  const mockReply = {
    code(s) {
      fastifyStatus = s;
      return this;
    },
    headers(h) {
      fastifyHeaders = h;
      return this;
    },
    send(p) {
      fastifyPayload = p;
      return p;
    },
  };
  await fastifyHandler({ method: "POST", body: { token } }, mockReply);
  assert.equal(fastifyStatus, 200);
  assert.equal(fastifyHeaders["cache-control"], "no-store");
  assert.ok(fastifyPayload.liveToken);

  // SvelteKit / Astro / Remix event
  const eventHandler = server.renewHandler.event({
    authorize: ({ ticket, request: event }) =>
      event.locals.userId === "u_1" && ticket.tags.includes("user:u_1"),
  });
  const evRes = await eventHandler({
    request: new Request("https://app.example.com/api/pgliven/renew", {
      method: "POST",
      body: JSON.stringify({ token }),
    }),
    locals: { userId: "u_1" },
  });
  assert.equal(evRes.status, 200);
  assert.ok((await evRes.json()).liveToken);

  // Custom adapter for any future framework
  const customAdapter = {
    readInput(ctx) {
      return {
        method: ctx.verb,
        body: ctx.payload,
        request: ctx,
      };
    },
    writeResult(result) {
      return { statusCode: result.status, headers: result.headers, json: result.body };
    },
  };
  const customHandler = server.renewHandler.custom(customAdapter, {
    authorize: ({ request: ctx }) => ctx.actor === "u_1",
  });
  const customOut = await customHandler({
    verb: "POST",
    payload: { token },
    actor: "u_1",
  });
  assert.equal(customOut.statusCode, 200);
  assert.equal(customOut.headers["cache-control"], "no-store");
  assert.ok(customOut.json.liveToken);
});
