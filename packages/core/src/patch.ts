import { extractKeyFromObject, extractKeyFromRow, mapRowToObject } from "./mapper.js";
import type { ColumnDescriptor, PatchOp } from "./protocol.js";

export interface RowState<T> {
  rows: unknown[][];
  data: T[];
}

function keyHash(key: readonly string[]): string {
  return key.length === 1 ? `1:${key[0]}` : JSON.stringify(key);
}

interface KeyedEntry<T> {
  hash: string;
  row?: unknown[];
  value: T;
}

function applyOpsLinear<T>(
  initial: KeyedEntry<T>[],
  ops: readonly PatchOp[],
  columns: ColumnDescriptor[],
  withRow: boolean,
): KeyedEntry<T>[] {
  // Fast O(N + M) path when ops follow the standard server format:
  // deletes first, followed by either strictly-ascending indexed upserts (ordered) or unindexed upserts (unordered).
  let seenUpsert = false;
  let allIndexed = true;
  let allUnindexed = true;
  let lastIndex = -1;
  let strictlyAscending = true;

  for (const op of ops) {
    if (op.op === "delete") {
      if (seenUpsert) {
        allIndexed = false;
        allUnindexed = false;
        break;
      }
    } else {
      seenUpsert = true;
      if (typeof op.index === "number") {
        allUnindexed = false;
        if (op.index <= lastIndex) strictlyAscending = false;
        lastIndex = op.index;
      } else {
        allIndexed = false;
      }
    }
  }

  if (allIndexed && strictlyAscending) {
    const removed = new Set<string>();
    const upserts: Array<{ index: number; entry: KeyedEntry<T> }> = [];
    for (const op of ops) {
      const h = keyHash(op.key);
      if (op.op === "delete") {
        removed.add(h);
      } else {
        removed.add(h);
        upserts.push({
          index: op.index as number,
          entry: {
            hash: h,
            row: withRow ? op.row : undefined,
            value: mapRowToObject<T>(op.row, columns),
          },
        });
      }
    }
    const survivors = initial.filter((e) => !removed.has(e.hash));
    if (upserts.length === 0) return survivors;

    const out: KeyedEntry<T>[] = [];
    let sIdx = 0;
    for (const u of upserts) {
      const target = Math.max(0, u.index);
      while (out.length < target && sIdx < survivors.length) {
        out.push(survivors[sIdx++]);
      }
      out.push(u.entry);
    }
    while (sIdx < survivors.length) {
      out.push(survivors[sIdx++]);
    }
    return out;
  }

  if (allUnindexed) {
    const deleted = new Set<string>();
    for (const op of ops) {
      if (op.op === "delete") deleted.add(keyHash(op.key));
    }
    const entries = deleted.size > 0 ? initial.filter((e) => !deleted.has(e.hash)) : initial.slice();
    const indexByHash = new Map<string, number>();
    for (let i = 0; i < entries.length; i++) {
      if (!indexByHash.has(entries[i].hash)) {
        indexByHash.set(entries[i].hash, i);
      }
    }
    for (const op of ops) {
      if (op.op !== "upsert") continue;
      const h = keyHash(op.key);
      const nextEntry: KeyedEntry<T> = {
        hash: h,
        row: withRow ? op.row : undefined,
        value: mapRowToObject<T>(op.row, columns),
      };
      const existingIdx = indexByHash.get(h);
      if (existingIdx !== undefined) {
        entries[existingIdx] = nextEntry;
      } else {
        indexByHash.set(h, entries.length);
        entries.push(nextEntry);
      }
    }
    return entries;
  }

  // General fallback for arbitrary interleaved/non-monotonic custom op sequences.
  const entries = initial.slice();
  for (const op of ops) {
    const h = keyHash(op.key);
    if (op.op === "delete") {
      for (let i = entries.length - 1; i >= 0; i--) {
        if (entries[i].hash === h) entries.splice(i, 1);
      }
    } else {
      const nextEntry: KeyedEntry<T> = {
        hash: h,
        row: withRow ? op.row : undefined,
        value: mapRowToObject<T>(op.row, columns),
      };
      if (typeof op.index === "number") {
        for (let i = entries.length - 1; i >= 0; i--) {
          if (entries[i].hash === h) entries.splice(i, 1);
        }
        const clamped = Math.max(0, Math.min(op.index, entries.length));
        entries.splice(clamped, 0, nextEntry);
      } else {
        const existingIdx = entries.findIndex((e) => e.hash === h);
        if (existingIdx !== -1) {
          entries[existingIdx] = nextEntry;
        } else {
          entries.push(nextEntry);
        }
      }
    }
  }
  return entries;
}

/**
 * Applies `PatchOp[]` directly on canonical `rows` + hydrated `data` together in `O(N + M)` time,
 * using exact canonical keys from `rows` (so microsecond `timestamptz` / `timestamp` / `date` PKs never drift!).
 *
 * - Ordered queries (`op.index !== undefined`): follows the server's LIS ordered-diff invariant.
 * - Unordered queries (`op.index === undefined`): replaces existing rows **in place** so editing
 *   a setting doesn't jump it to the bottom of the list!
 */
export function applyPatchOpsToState<T>(
  prev: RowState<T>,
  ops: readonly PatchOp[],
  columns: ColumnDescriptor[],
  pkIndices: number[],
): RowState<T> {
  if (ops.length === 0) {
    return { rows: prev.rows.slice(), data: prev.data.slice() };
  }

  const initial: KeyedEntry<T>[] = prev.rows.map((row, i) => ({
    hash: keyHash(extractKeyFromRow(row, pkIndices)),
    row,
    value: prev.data[i],
  }));
  const entries = applyOpsLinear(initial, ops, columns, true);

  return {
    rows: entries.map((e) => e.row as unknown[]),
    data: entries.map((e) => e.value),
  };
}

/**
 * Convenience helper applying `PatchOp[]` directly to mapped JS objects (when raw `rows` aren't stored).
 */
export function applyPatchOps<T>(
  prev: readonly T[],
  ops: readonly PatchOp[],
  columns: ColumnDescriptor[],
  pkIndices: number[],
): T[] {
  if (ops.length === 0) return prev.slice();

  const initial: KeyedEntry<T>[] = prev.map((value) => ({
    hash: keyHash(extractKeyFromObject(value, columns, pkIndices)),
    value,
  }));
  return applyOpsLinear(initial, ops, columns, false).map((e) => e.value);
}
