import assert from "node:assert/strict";
import test from "node:test";

import {
  createPGLivenClient,
  executePGLivenFetch,
  normalizeWsUrl,
  PGLivenHttpError,
} from "../dist/index.js";

test("normalizeWsUrl converts http/https, appends /ws, and preserves query strings", () => {
  assert.equal(normalizeWsUrl("http://localhost:4400"), "ws://localhost:4400/ws");
  assert.equal(normalizeWsUrl("https://live.example.com/"), "wss://live.example.com/ws");
  assert.equal(normalizeWsUrl("wss://live.example.com/ws"), "wss://live.example.com/ws");
  assert.equal(normalizeWsUrl("ws://127.0.0.1:4400/ws/"), "ws://127.0.0.1:4400/ws");
  assert.equal(
    normalizeWsUrl("https://live.example.com/ws?v=1"),
    "wss://live.example.com/ws?v=1",
  );
  assert.equal(
    normalizeWsUrl("https://live.example.com?v=1"),
    "wss://live.example.com/ws?v=1",
  );
});

test("executePGLivenFetch supports baseUrl, async Bearer headers, custom fetch without clobbering credentials, and typed 401 errors", async () => {
  const seen = [];
  const customFetch = async (url, init) => {
    seen.push({ url, init });
    if (String(url).includes("/unauth")) {
      return new Response("Unauthorized", { status: 401 });
    }
    return new Response(JSON.stringify({ ok: true }), { status: 200 });
  };

  // When credentials is omitted, RequestInit MUST NOT include credentials (preserves custom fetch defaults!)
  await executePGLivenFetch(
    "/api/tasks",
    {
      baseUrl: "https://api.example.com/",
      headers: async () => ({ Authorization: "Bearer tok-123" }),
      fetch: customFetch,
    },
    { method: "POST", defaultContentType: "application/json", body: "{}" },
  );
  assert.equal(seen[0].url, "https://api.example.com/api/tasks");
  assert.equal("credentials" in seen[0].init, false);
  assert.equal(seen[0].init.headers.get("authorization"), "Bearer tok-123");
  assert.equal(seen[0].init.headers.get("content-type"), "application/json");

  // When credentials is explicitly set (e.g. cross-origin Vite SPA), forward it
  await executePGLivenFetch("/api/tasks", {
    baseUrl: "https://api.example.com",
    credentials: "include",
    fetch: customFetch,
  });
  assert.equal(seen[1].init.credentials, "include");

  // 401 throws PGLivenHttpError with numeric status
  await assert.rejects(
    executePGLivenFetch("/api/unauth", { baseUrl: "https://api.example.com", fetch: customFetch }),
    (err) => err instanceof PGLivenHttpError && err.status === 401,
  );
});

function createMockTabEnvironment() {
  const channels = new Map();

  class MockBroadcastChannel {
    constructor(name) {
      this.name = name;
      this.listeners = new Set();
      this.closed = false;
      if (!channels.has(name)) channels.set(name, new Set());
      channels.get(name).add(this);
    }
    postMessage(data) {
      if (this.closed) return;
      const peers = channels.get(this.name);
      if (!peers) return;
      const cloned = structuredClone(data);
      for (const peer of peers) {
        if (peer === this || peer.closed) continue;
        queueMicrotask(() => {
          if (peer.closed) return;
          for (const fn of peer.listeners) fn({ data: structuredClone(cloned) });
        });
      }
    }
    addEventListener(type, fn) {
      if (type === "message") this.listeners.add(fn);
    }
    removeEventListener(type, fn) {
      if (type === "message") this.listeners.delete(fn);
    }
    close() {
      this.closed = true;
      channels.get(this.name)?.delete(this);
    }
  }

  const lockQueues = new Map();
  const locks = {
    request(name, cb) {
      const prev = lockQueues.get(name) ?? Promise.resolve();
      const next = prev.then(() => Promise.resolve(cb()));
      lockQueues.set(
        name,
        next.catch(() => {}),
      );
      return next;
    },
  };

  const sockets = [];
  class MockWebSocket {
    static CONNECTING = 0;
    static OPEN = 1;
    static CLOSING = 2;
    static CLOSED = 3;
    constructor(url) {
      this.url = url;
      this.readyState = MockWebSocket.OPEN;
      this.sent = [];
      this.listeners = new Map();
      sockets.push(this);
      queueMicrotask(() => {
        this.emit("message", { data: JSON.stringify({ type: "hello", bootId: "boot-1" }) });
      });
    }
    addEventListener(type, fn) {
      if (!this.listeners.has(type)) this.listeners.set(type, new Set());
      this.listeners.get(type).add(fn);
    }
    send(raw) {
      this.sent.push(JSON.parse(raw));
    }
    close(code = 1000) {
      if (this.readyState === MockWebSocket.CLOSED) return;
      this.readyState = MockWebSocket.CLOSED;
      this.emit("close", { code });
    }
    emit(type, ev) {
      for (const fn of this.listeners.get(type) ?? []) fn(ev);
    }
  }

  return { MockBroadcastChannel, locks, MockWebSocket, sockets };
}

function makeEnvelope(token, title) {
  return {
    data: [{ id: 1, title }],
    rows: [[1, title]],
    columns: [
      { index: 0, path: ["id"], type: "number" },
      { index: 1, path: ["title"], type: "string" },
    ],
    pk: [0],
    liveToken: token,
    expiresAt: Date.now() + 600_000,
    url: "https://live.example.com",
  };
}

test("multi-tab sharing multiplexes leader + follower over 1 WebSocket and fails over cleanly", async () => {
  const { MockBroadcastChannel, locks, MockWebSocket, sockets } = createMockTabEnvironment();
  const opts = {
    url: "https://live.example.com",
    sharedTab: true,
    visibilityPauseMs: 0,
    closeLingerMs: 0,
    WebSocket: MockWebSocket,
    BroadcastChannel: MockBroadcastChannel,
    locks,
  };

  const tab1 = createPGLivenClient(opts);
  const tab2 = createPGLivenClient(opts);

  await new Promise((r) => setTimeout(r, 20));
  assert.equal(tab1.getTabRole(), "leader");
  assert.equal(tab2.getTabRole(), "follower");

  const sub1 = tab1.subscribe(makeEnvelope("tok-1", "Init 1"));
  const sub2 = tab2.subscribe(makeEnvelope("tok-2", "Init 2"));

  await new Promise((r) => setTimeout(r, 30));

  // Only ONE WebSocket opened across both tabs!
  assert.equal(sockets.length, 1);
  const ws1 = sockets[0];
  const subMsgs = ws1.sent.filter((m) => m.type === "subscribe");
  assert.equal(subMsgs.length, 2);

  const leaderWireSub = subMsgs.find((m) => m.token === "tok-1");
  const followerWireSub = subMsgs.find((m) => m.token === "tok-2");
  assert.ok(leaderWireSub && followerWireSub);
  assert.ok(followerWireSub.subId.startsWith("r:"));

  // Push live snapshot to follower tab through the leader's WebSocket
  ws1.emit("message", {
    data: JSON.stringify({
      type: "snapshot",
      subId: followerWireSub.subId,
      version: 2,
      rows: [[1, "From Server"]],
    }),
  });
  await new Promise((r) => setTimeout(r, 20));

  assert.equal(sub2.getStatus(), "live");
  assert.equal(sub2.getVersion(), 2);
  assert.deepEqual(sub2.getData(), [{ id: 1, title: "From Server" }]);

  // Close leader tab -> follower immediately takes over the Web Lock and opens a new WebSocket!
  tab1.close();
  await new Promise((r) => setTimeout(r, 30));

  assert.equal(tab2.getTabRole(), "leader");
  assert.equal(sockets.length, 2);
  const ws2 = sockets[1];
  const promotedSub = ws2.sent.find((m) => m.type === "subscribe" && m.token === "tok-2");
  assert.ok(promotedSub, "promoted follower must re-subscribe its active query on the new socket");
  assert.equal(promotedSub.version, 2, "must resume incrementally using its last known version");

  sub1.unsubscribe();
  sub2.unsubscribe();
  tab2.close();
});

test("stale patches <= sub.version are ignored and 401 renew stops retrying and triggers onExpired", async () => {
  const { MockWebSocket, sockets } = createMockTabEnvironment();
  let expiredCalls = 0;
  let renewCalls = 0;

  const client = createPGLivenClient({
    url: "https://live.example.com",
    sharedTab: false,
    visibilityPauseMs: 0,
    closeLingerMs: 0,
    WebSocket: MockWebSocket,
    renewUrl: "/api/pgliven/renew",
    baseUrl: "https://api.example.com",
    fetch: async () => {
      renewCalls++;
      return new Response("Unauthorized", { status: 401 });
    },
  });

  const sub = client.subscribe(makeEnvelope("tok-1", "Init"), {
    onExpired: () => {
      expiredCalls++;
    },
  });
  await new Promise((r) => setTimeout(r, 20));
  const ws = sockets[0];
  const subMsg = ws.sent.find((m) => m.type === "subscribe");

  // Server sends Snapshot(v12) = [Y, A, X]
  ws.emit("message", {
    data: JSON.stringify({
      type: "snapshot",
      subId: subMsg.subId,
      version: 12,
      rows: [
        [3, "Y"],
        [1, "A"],
        [2, "X"],
      ],
    }),
  });
  // Stale Patch(v11) tries to move X to index 1 -> MUST be ignored!
  ws.emit("message", {
    data: JSON.stringify({
      type: "patch",
      subId: subMsg.subId,
      version: 11,
      ops: [{ op: "upsert", key: ["2"], row: [2, "X"], index: 1 }],
    }),
  });
  assert.deepEqual(
    sub.getData().map((r) => r.title),
    ["Y", "A", "X"],
    "stale patch <= snapshot version must not corrupt row order",
  );

  // Server sends EXPIRED -> renew hits 401 -> stops immediately after 1 call & invokes onExpired fallback!
  ws.emit("message", {
    data: JSON.stringify({
      type: "error",
      subId: subMsg.subId,
      code: "EXPIRED",
      message: "expired",
    }),
  });
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(renewCalls, 1, "401 must not retry in a loop");
  assert.equal(expiredCalls, 1, "failed renewal must fall back to onExpired refetch");

  // pause() / resume() transitions status cleanly
  client.pause();
  assert.equal(sub.getStatus(), "paused");
  client.resume();
  assert.equal(sub.getStatus(), "reconnecting");

  client.close();
});
