import assert from "node:assert/strict";
import test from "node:test";

import {
  PGLivenProvider,
  createClientPauseController,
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

test("createClientPauseController pauses and resumes lazy envelope clients without stomping manual pauses", () => {
  const makeFakeClient = () => {
    const events = [];
    return {
      events,
      pause() {
        events.push("pause");
      },
      resume() {
        events.push("resume");
      },
    };
  };

  const ctrl = createClientPauseController();
  const lazyClient = makeFakeClient();
  const manualClient = makeFakeClient();

  // Provider starts unpaused with no explicit `url` (`primaryClient = null`);
  // a hook registers a lazy envelope-resolved client.
  const unreg1 = ctrl.registerClient(lazyClient);
  const unreg2 = ctrl.registerClient(lazyClient); // second hook sharing same client
  assert.deepEqual(lazyClient.events, []);

  // Toggling paused -> true pauses the lazy client even though provider has no `url`.
  ctrl.setPaused(true, null);
  assert.deepEqual(lazyClient.events, ["pause"]);

  // Unmounting 1 of 2 hooks keeps the shared client tracked.
  unreg1();
  ctrl.setPaused(false, null);
  assert.deepEqual(lazyClient.events, ["pause", "resume"]);

  // Unmounting last hook while paused, then resuming provider before a new hook mounts:
  ctrl.setPaused(true, null);
  assert.deepEqual(lazyClient.events, ["pause", "resume", "pause"]);
  unreg2();
  ctrl.setPaused(false, null);
  // Re-registering the same shared client resumes it automatically so it is never stranded.
  const unreg3 = ctrl.registerClient(lazyClient);
  assert.deepEqual(lazyClient.events, ["pause", "resume", "pause", "resume"]);
  unreg3();

  // A client that was NEVER paused by the controller is NOT unexpectedly resumed on register.
  const unregManual = ctrl.registerClient(manualClient);
  assert.deepEqual(manualClient.events, []);
  unregManual();
});
