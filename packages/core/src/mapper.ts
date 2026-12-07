import type {
  AnyLiveQueryEnvelope,
  ColumnDescriptor,
  LiveQueryEnvelope,
  WireLiveQueryEnvelope,
} from "./protocol.js";

const FORBIDDEN_PATH_SEGMENTS = new Set(["__proto__", "constructor", "prototype"]);

/**
 * Hydrates a single canonical wire cell into its target JS value according to `col.jsMode`.
 * Used identically on SSR hydration AND live WebSocket updates -> zero shape drift!
 */
export function hydrateCell(value: unknown, col: ColumnDescriptor): unknown {
  if (value === null || value === undefined) {
    return null;
  }
  if (col.relation) {
    if (col.relation.mode === "many") {
      if (!Array.isArray(value)) return [];
      return value.map((item) =>
        Array.isArray(item) ? mapRowToObject(item, col.relation!.columns) : item,
      );
    }
    if (Array.isArray(value)) {
      return mapRowToObject(value, col.relation.columns);
    }
    return value;
  }
  switch (col.jsMode) {
    case "date": {
      if (typeof value === "string") {
        if (value === "infinity" || value === "-infinity") return value;
        return new Date(value);
      }
      return value;
    }
    case "date_utc": {
      // Drizzle default `timestamp()` (without timezone) interprets naive timestamps as UTC!
      if (typeof value === "string") {
        if (value === "infinity" || value === "-infinity") return value;
        const normalized = value.includes("T") ? value : value.replace(" ", "T");
        return new Date(normalized.endsWith("Z") ? normalized : `${normalized}Z`);
      }
      return value;
    }
    case "bigint": {
      if (typeof value === "string" || typeof value === "number") {
        return BigInt(value);
      }
      return value;
    }
    case "number": {
      if (typeof value === "string" || typeof value === "number") {
        return Number(value);
      }
      return value;
    }
    default:
      return value;
  }
}

/**
 * Converts a single canonical positional row (`unknown[]`) into a JS object using `columns`.
 * - Supports flat paths (`["id"]`) and nested join paths (`["orgs", "name"]`).
 * - Guards against `__proto__` / `constructor` / `prototype` pollution.
 * - Sets any `nullableGroup` (outer-joined table object) to `null` when ALL its columns are `null`,
 *   matching Drizzle ORM `LEFT JOIN` semantics 100%!
 */
export function mapRowToObject<T = Record<string, unknown>>(
  row: unknown[],
  columns: ColumnDescriptor[],
): T {
  const root: Record<string, unknown> = {};
  const groupNonNull = new Map<string, boolean>();

  for (const col of columns) {
    if (col.path.some((seg) => FORBIDDEN_PATH_SEGMENTS.has(seg))) {
      continue;
    }
    const rawVal = row[col.index];
    const val = hydrateCell(rawVal, col);

    if (col.nullableGroup) {
      const prev = groupNonNull.get(col.nullableGroup) ?? false;
      groupNonNull.set(col.nullableGroup, prev || (rawVal !== null && rawVal !== undefined));
    }

    if (col.path.length === 1) {
      root[col.path[0]] = val;
    } else if (col.path.length > 1) {
      let cur = root;
      for (let i = 0; i < col.path.length - 1; i++) {
        const seg = col.path[i];
        const next = cur[seg];
        if (next === null || typeof next !== "object") {
          cur[seg] = {};
        }
        cur = cur[seg] as Record<string, unknown>;
      }
      cur[col.path[col.path.length - 1]] = val;
    }
  }

  for (const [groupKey, hasAnyNonNull] of groupNonNull) {
    if (!hasAnyNonNull && !FORBIDDEN_PATH_SEGMENTS.has(groupKey)) {
      root[groupKey] = null;
    }
  }

  return root as T;
}

export function mapRowsToObjects<T = Record<string, unknown>>(
  rows: unknown[][],
  columns: ColumnDescriptor[],
): T[] {
  return rows.map((row) => mapRowToObject<T>(row, columns));
}

/**
 * Creates a plain-object `LiveQueryEnvelope<T>` that passes React 19 Server Component (RSC)
 * Flight serialization cleanly (pure `Object.prototype`, all enumerable properties, no `toJSON()`).
 */
export function createLiveEnvelope<T>(input: {
  rows: unknown[][];
  liveToken: string;
  expiresAt: number;
  columns: ColumnDescriptor[];
  pk: number[];
  url?: string;
}): LiveQueryEnvelope<T> {
  return {
    rows: input.rows,
    data: mapRowsToObjects<T>(input.rows, input.columns),
    liveToken: input.liveToken,
    expiresAt: input.expiresAt,
    columns: input.columns,
    pk: input.pk,
    ...(input.url ? { url: input.url } : {}),
  };
}

/**
 * Strips hydrated `data` from a `LiveQueryEnvelope`, returning only the compact, 100% JSON-safe
 * canonical wire payload (`rows`, `liveToken`, `expiresAt`, `columns`, `pk`, and optional `url`).
 * Preserves row type `T` so hooks & `PGLivenClient.subscribe()` remain strongly typed.
 */
export function toWireEnvelope<T>(
  envelope: AnyLiveQueryEnvelope<T>,
): WireLiveQueryEnvelope<T> {
  return {
    rows: envelope.rows,
    liveToken: envelope.liveToken,
    expiresAt: envelope.expiresAt,
    columns: envelope.columns,
    pk: envelope.pk,
    ...(envelope.url ? { url: envelope.url } : {}),
  };
}

/**
 * Serializes any live query envelope as a compact, BigInt-safe JSON `Response` with
 * `Cache-Control: no-store` (tickets are per-user/session and must never be shared in caches).
 */
export function toLiveResponse<T>(
  envelope: AnyLiveQueryEnvelope<T>,
  init?: ResponseInit,
): Response {
  const headers = new Headers(init?.headers);
  if (!headers.has("cache-control")) {
    headers.set("cache-control", "no-store");
  }
  return Response.json(toWireEnvelope(envelope), { ...init, headers });
}

/**
 * Hydrates a `LiveQueryEnvelope<T>` on the client (whether received via `Response.json()`
 * without `data`, via Next.js RSC props, or directly in memory).
 */
export function hydrateEnvelope<T>(
  envelope: Pick<LiveQueryEnvelope<T>, "liveToken" | "columns" | "pk"> & {
    rows?: unknown[][];
    data?: T[];
    expiresAt?: number;
    url?: string;
  },
): LiveQueryEnvelope<T> {
  if (Array.isArray(envelope.rows)) {
    return {
      rows: envelope.rows,
      data: mapRowsToObjects<T>(envelope.rows, envelope.columns),
      liveToken: envelope.liveToken,
      expiresAt: envelope.expiresAt ?? 0,
      columns: envelope.columns,
      pk: envelope.pk,
      ...(envelope.url ? { url: envelope.url } : {}),
    };
  }
  return {
    rows: [],
    data: Array.isArray(envelope.data) ? envelope.data.slice() : [],
    liveToken: envelope.liveToken,
    expiresAt: envelope.expiresAt ?? 0,
    columns: envelope.columns,
    pk: envelope.pk,
    ...(envelope.url ? { url: envelope.url } : {}),
  };
}

function keySegmentToString(value: unknown): string {
  if (value === null || value === undefined) return "null";
  if (typeof value === "string") return value;
  if (typeof value === "bigint") return value.toString();
  if (typeof value === "number" || typeof value === "boolean") return String(value);
  return JSON.stringify(value);
}

/**
 * Extracts the composite primary key tuple from a raw canonical positional row.
 * Matches Rust's `diff.rs::extract_key` 100% identically (including microsecond timestamps!).
 */
export function extractKeyFromRow(row: unknown[], pkIndices: number[]): string[] {
  return pkIndices.map((idx) => keySegmentToString(row[idx]));
}

export function extractKeyFromObject(
  obj: unknown,
  columns: ColumnDescriptor[],
  pkIndices: number[],
): string[] {
  return pkIndices.map((pkIdx) => {
    const col = columns.find((c) => c.index === pkIdx) ?? columns[pkIdx];
    if (!col || obj === null || typeof obj !== "object") return "null";
    let cur: unknown = obj;
    for (const seg of col.path) {
      if (cur === null || typeof cur !== "object") {
        cur = undefined;
        break;
      }
      cur = (cur as Record<string, unknown>)[seg];
    }
    return keySegmentToString(cur);
  });
}

export function keysEqual(a: string[], b: string[]): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}
