import { extractKeyFromObject, extractKeyFromRow, keysEqual, mapRowToObject } from "./mapper.js";
import type { ColumnDescriptor, PatchOp } from "./protocol.js";

export interface RowState<T> {
  rows: unknown[][];
  data: T[];
}

/**
 * Applies `PatchOp[]` directly on canonical `rows` + hydrated `data` together, using exact
 * canonical keys from `rows` (so microsecond `timestamptz` / `timestamp` / `date` PKs never drift!).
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

  const entries: Array<{ key: string[]; row: unknown[]; value: T }> = prev.rows.map((row, i) => ({
    key: extractKeyFromRow(row, pkIndices),
    row,
    value: prev.data[i],
  }));

  for (const op of ops) {
    if (op.op === "delete") {
      for (let i = entries.length - 1; i >= 0; i--) {
        if (keysEqual(entries[i].key, op.key)) {
          entries.splice(i, 1);
        }
      }
    } else {
      const mapped = mapRowToObject<T>(op.row, columns);
      const nextEntry = { key: op.key, row: op.row, value: mapped };

      if (typeof op.index === "number") {
        for (let i = entries.length - 1; i >= 0; i--) {
          if (keysEqual(entries[i].key, op.key)) {
            entries.splice(i, 1);
          }
        }
        const clamped = Math.max(0, Math.min(op.index, entries.length));
        entries.splice(clamped, 0, nextEntry);
      } else {
        // Unordered query: replace in place if key already exists; push if new!
        const existingIdx = entries.findIndex((e) => keysEqual(e.key, op.key));
        if (existingIdx !== -1) {
          entries[existingIdx] = nextEntry;
        } else {
          entries.push(nextEntry);
        }
      }
    }
  }

  return {
    rows: entries.map((e) => e.row),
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

  const items: Array<{ key: string[]; value: T }> = prev.map((value) => ({
    key: extractKeyFromObject(value, columns, pkIndices),
    value,
  }));

  for (const op of ops) {
    if (op.op === "delete") {
      for (let i = items.length - 1; i >= 0; i--) {
        if (keysEqual(items[i].key, op.key)) {
          items.splice(i, 1);
        }
      }
    } else {
      const mapped = mapRowToObject<T>(op.row, columns);
      const entry = { key: op.key, value: mapped };
      if (typeof op.index === "number") {
        for (let i = items.length - 1; i >= 0; i--) {
          if (keysEqual(items[i].key, op.key)) {
            items.splice(i, 1);
          }
        }
        const clamped = Math.max(0, Math.min(op.index, items.length));
        items.splice(clamped, 0, entry);
      } else {
        const existingIdx = items.findIndex((it) => keysEqual(it.key, op.key));
        if (existingIdx !== -1) {
          items[existingIdx] = entry;
        } else {
          items.push(entry);
        }
      }
    }
  }

  return items.map((it) => it.value);
}
