import assert from "node:assert/strict";
import test from "node:test";

import { PGLivenProvider, useLiveQuery, useLiveTanStackQuery, usePGLivenClient } from "../dist/index.js";

test("react SDK exports hooks and provider cleanly", () => {
  assert.equal(typeof PGLivenProvider, "function");
  assert.equal(typeof usePGLivenClient, "function");
  assert.equal(typeof useLiveQuery, "function");
  assert.equal(typeof useLiveTanStackQuery, "function");
});
