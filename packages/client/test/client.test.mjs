import assert from "node:assert/strict";
import test from "node:test";

import { createPGLivenClient, normalizeWsUrl } from "../dist/index.js";

test("normalizeWsUrl converts http/https and appends /ws cleanly", () => {
  assert.equal(normalizeWsUrl("http://localhost:4400"), "ws://localhost:4400/ws");
  assert.equal(normalizeWsUrl("https://live.example.com/"), "wss://live.example.com/ws");
  assert.equal(normalizeWsUrl("wss://live.example.com/ws"), "wss://live.example.com/ws");
  assert.equal(normalizeWsUrl("ws://127.0.0.1:4400/ws/"), "ws://127.0.0.1:4400/ws");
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
