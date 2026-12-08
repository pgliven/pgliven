import assert from "node:assert/strict";
import test from "node:test";

import {
  PGLivenProvider,
  foldOptimisticData,
  useLiveQuery,
  useLiveTanStackQuery,
  usePGLivenClient,
} from "../dist/index.js";

test("react SDK exports hooks and provider cleanly", () => {
  assert.equal(typeof PGLivenProvider, "function");
  assert.equal(typeof usePGLivenClient, "function");
  assert.equal(typeof useLiveQuery, "function");
  assert.equal(typeof useLiveTanStackQuery, "function");
  assert.equal(typeof foldOptimisticData, "function");
});

test("foldOptimisticData layers pending patches in order and preserves base when empty", () => {
  const base = [
    { id: 1, title: "A", done: false },
    { id: 2, title: "B", done: false },
  ];
  assert.equal(foldOptimisticData(base, []), base);

  const folded = foldOptimisticData(base, [
    {
      id: 1,
      settled: false,
      updater: (rows) => rows.map((r) => (r.id === 1 ? { ...r, done: true } : r)),
    },
    {
      id: 2,
      settled: true,
      updater: (rows) => [...rows, { id: 3, title: "C", done: false }],
    },
  ]);

  assert.deepEqual(folded, [
    { id: 1, title: "A", done: true },
    { id: 2, title: "B", done: false },
    { id: 3, title: "C", done: false },
  ]);
  // Authoritative base array was never mutated
  assert.equal(base.length, 2);
  assert.equal(base[0].done, false);
});
