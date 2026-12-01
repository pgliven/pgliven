import assert from "node:assert/strict";
import test from "node:test";

import { normalizeWsUrl } from "../dist/index.js";

test("normalizeWsUrl converts http/https and appends /ws cleanly", () => {
  assert.equal(normalizeWsUrl("http://localhost:4400"), "ws://localhost:4400/ws");
  assert.equal(normalizeWsUrl("https://live.example.com/"), "wss://live.example.com/ws");
  assert.equal(normalizeWsUrl("wss://live.example.com/ws"), "wss://live.example.com/ws");
  assert.equal(normalizeWsUrl("ws://127.0.0.1:4400/ws/"), "ws://127.0.0.1:4400/ws");
});
