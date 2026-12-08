export interface RelationDescriptor {
  /** `"one"` hydrates a positional JSON array into one object (or `null`); `"many"` hydrates an array of positional arrays into `object[]`. */
  mode: "one" | "many";
  columns: ColumnDescriptor[];
}

export interface ColumnDescriptor {
  /** Positional column index in Postgres result rows. */
  index: number;
  /** Output JS property path (e.g. ["id"] or ["tasks", "title"] for joins). */
  path: string[];
  /** Postgres canonical type name (e.g. "int4", "int8", "timestamptz", "bool"). */
  pgType: string;
  /**
   * JS hydration hint when mapping canonical wire values to JS objects:
   * - `"date"`: `timestamptz` -> `new Date(isoUtc)`
   * - `"date_utc"`: naive `timestamp` (Drizzle default) -> `new Date(iso + "Z")`
   * - `"bigint"`: `int8` -> `BigInt(str)`
   * - `"number"`: `int8` / `count(*)` -> `Number(str)`
   */
  jsMode?: "default" | "date" | "date_utc" | "bigint" | "number";
  /**
   * Top-level property key of an outer-joined table object (e.g. `"orgs"` in a LEFT JOIN).
   * When ALL columns in this group are `null`, the mapped object property becomes `null`
   * instead of `{ id: null, ... }` — matching Drizzle ORM semantics!
   */
  nullableGroup?: string;
  /**
   * Nested relational descriptor used by Drizzle `db.query.*.findMany({ with: ... })` / `findFirst()`.
   * Hydrates positional `json_build_array` / `json_agg` payloads identically on SSR and live WS updates.
   */
  relation?: RelationDescriptor;
}

export interface RlsContext {
  role?: string;
  claims?: Record<string, string>;
}

export interface TicketPayload {
  sql: string;
  params: Array<string | null>;
  pk: string[];
  hash?: string;
  rls?: RlsContext;
  tags: string[];
  /** Optional per-query row limit override signed by the backend (clamped to server hard ceiling). */
  max_rows?: number;
  iat: number;
  /** Original issued-at timestamp carried across renewals so revocation cannot be bypassed. */
  orig_iat?: number;
  exp: number;
}

/**
 * Wire-safe live query envelope returned by `pgliven.query(...)`.
 *
 * - `rows`: Canonical positional rows (re-hydrated identically on the client from `rows` + `columns`).
 * - `data`: Hydrated JS objects (real `Date`, `BigInt`, etc.) ready for immediate SSR rendering.
 *   Plain object safe for Next.js RSC props (`<Client initial={env} />`) and `Response.json(env)`.
 *   For queries with JS `BigInt` columns in `Response.json()`, wrap with `toWireEnvelope(env)`.
 */
export interface LiveQueryEnvelope<T = unknown> {
  rows: unknown[][];
  data: T[];
  liveToken: string;
  /** Ticket expiry Unix timestamp in milliseconds (used by client to schedule ~70% TTL renewal). */
  expiresAt: number;
  columns: ColumnDescriptor[];
  /** Positional primary key indices in `rows` / `columns` (empty = full snapshot replace). */
  pk: number[];
  /** Optional public PGLiven server URL so clients can auto-connect without `NEXT_PUBLIC_PGLIVEN_URL`. */
  url?: string;
}

/**
 * Compact, 100% JSON-safe wire form of `LiveQueryEnvelope<T>` (omits hydrated `data`).
 * Preserves row type `T` via phantom property `__rowType` (never present at runtime).
 */
export interface WireLiveQueryEnvelope<T = unknown> {
  rows: unknown[][];
  liveToken: string;
  expiresAt: number;
  columns: ColumnDescriptor[];
  pk: number[];
  url?: string;
  readonly __rowType?: T;
}

export type AnyLiveQueryEnvelope<T = unknown> =
  | LiveQueryEnvelope<T>
  | WireLiveQueryEnvelope<T>;

export type PatchOp =
  | { op: "upsert"; key: string[]; row: unknown[]; index?: number }
  | { op: "delete"; key: string[] };

export type ServerMessage =
  | { type: "hello"; bootId: string }
  | { type: "subscribed"; subId: string; version: number }
  | { type: "snapshot"; subId: string; version: number; rows: unknown[][] }
  | { type: "patch"; subId: string; version: number; ops: PatchOp[] }
  | { type: "resync"; subId: string; reason: string }
  | { type: "error"; subId?: string; code: string; message: string };

export type ClientMessage =
  | { type: "subscribe"; subId: string; token: string; version?: number; fresh?: boolean }
  | { type: "renew"; subId: string; token: string }
  | { type: "unsubscribe"; subId: string };
