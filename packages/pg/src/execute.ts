import {
  canonicalHashRows,
  createLiveEnvelope,
  encodePgTextValue,
  formatParamForTicket,
  pgOidToTypeName,
  unsupportedPgResultOid,
  type ColumnDescriptor,
  type LiveQueryEnvelope,
  type PGLivenServerClient,
  type RlsContext,
} from "@pgliven/core";
import type { Pool, PoolClient, QueryArrayConfig } from "pg";

/** Minimal pool/client interface compatible with `node-postgres` (`pg.Pool`). */
export interface PgConnectable {
  connect(): Promise<PoolClient>;
}

export interface CanonicalExecOptions {
  rls?: RlsContext;
  /** Optional custom column descriptors (used by `@pgliven/drizzle` for camelCase / nested joins). */
  columns?: ColumnDescriptor[];
  /** Statement timeout in milliseconds (default 5000ms). */
  statementTimeoutMs?: number;
  /** Maximum rows allowed per live query (default 5000, matching server default). */
  maxQueryRows?: number;
}

export interface CanonicalExecResult {
  rows: unknown[][];
  columns: ColumnDescriptor[];
  fieldNames: string[];
  fieldOids: number[];
}

export interface LiveQueryOptions {
  /** Primary key column names or 0-based column indices (e.g. `["id"]` or `[0]`). */
  pk?: Array<string | number>;
  /** Revocation tags attached to the encrypted ticket (e.g. `["org:acme", "user:42"]`). */
  tags?: string[];
  /** Optional Postgres RLS role & allowlisted claims. */
  rls?: RlsContext;
  /** Ticket lifetime in seconds (defaults to server client's `defaultTtlSecs`). */
  ttlSecs?: number;
  /** Statement timeout in milliseconds (default 5000ms). */
  statementTimeoutMs?: number;
  /** Maximum rows allowed per live query (default 5000). */
  maxQueryRows?: number;
}

/**
 * Identity type-parser table for `node-postgres` so every cell comes back as its exact
 * Postgres wire-text string (zero local-timezone Date coercion or float rounding drift!).
 */
const RAW_TEXT_TYPES = {
  getTypeParser: () => (val: string) => val,
};

/**
 * Executes a read-only SQL query inside `BEGIN TRANSACTION READ ONLY` with PGLiven's canonical
 * session settings (`TimeZone=UTC`, `DateStyle=ISO`, `IntervalStyle=postgres`, `extra_float_digits=1`)
 * and guaranteed `ROLLBACK`, returning canonical positional JSON rows matching Rust byte-for-byte.
 *
 * Security & Parity Invariants:
 * - Always uses Postgres extended query protocol (`queryMode: "extended"`) so param-less
 *   multi-statement strings can NEVER escape `BEGIN TRANSACTION READ ONLY`.
 * - Folds all `set_config` calls (timeout, canonical settings, RLS role & claims) into ONE round trip.
 * - Fails fast if `rls.claims` is passed without `rls.role`, on unsupported binary result OIDs,
 *   on column-descriptor length mismatch, or when rows exceed `maxQueryRows`.
 */
export async function executeCanonicalQuery(
  pool: PgConnectable,
  sql: string,
  formattedParams: ReadonlyArray<string | null> = [],
  options?: CanonicalExecOptions,
): Promise<CanonicalExecResult> {
  if (options?.rls?.claims && Object.keys(options.rls.claims).length > 0 && !options.rls.role) {
    throw new Error("RLS claims require an explicit allowlisted `rls.role`");
  }

  const client = await pool.connect();
  const timeoutMs = options?.statementTimeoutMs ?? 5000;
  const rawMaxRows = options?.maxQueryRows ?? 5000;
  if (!Number.isFinite(rawMaxRows) || Math.floor(rawMaxRows) < 1) {
    throw new Error(`Invalid maxQueryRows: ${String(rawMaxRows)} (must be a positive integer)`);
  }
  const maxRows = Math.floor(rawMaxRows);

  try {
    await client.query("BEGIN TRANSACTION READ ONLY");

    // Fold all session settings + optional RLS role/claims into ONE single SQL round trip!
    const setExprs: string[] = [
      "pg_catalog.set_config('statement_timeout', $1, true)",
      "pg_catalog.set_config('TimeZone', 'UTC', true)",
      "pg_catalog.set_config('DateStyle', 'ISO', true)",
      "pg_catalog.set_config('IntervalStyle', 'postgres', true)",
      "pg_catalog.set_config('extra_float_digits', '1', true)",
    ];
    const setVals: string[] = [`${timeoutMs}ms`];

    if (options?.rls?.role) {
      setVals.push(options.rls.role);
      setExprs.push(`pg_catalog.set_config('role', $${setVals.length}, true)`);
    }
    if (options?.rls?.claims) {
      for (const [k, v] of Object.entries(options.rls.claims)) {
        setVals.push(k);
        const kIdx = setVals.length;
        setVals.push(v);
        const vIdx = setVals.length;
        setExprs.push(`pg_catalog.set_config($${kIdx}, $${vIdx}, true)`);
      }
    }
    await client.query(`SELECT ${setExprs.join(", ")}`, setVals);

    // Force Postgres extended query protocol (blocks multi-statement simple-protocol injection!).
    const queryConfig = {
      text: sql,
      values: formattedParams as unknown[],
      rowMode: "array",
      queryMode: "extended",
      types: RAW_TEXT_TYPES as unknown as QueryArrayConfig["types"],
    } as QueryArrayConfig;

    const res = await client.query(queryConfig);
    if (res.rows.length > maxRows) {
      throw new Error(`Query returned ${res.rows.length} rows, exceeding maxQueryRows (${maxRows})`);
    }

    const fieldNames = res.fields.map((f) => f.name);
    const fieldOids = res.fields.map((f) => f.dataTypeID);

    for (let idx = 0; idx < fieldOids.length; idx++) {
      const badType = unsupportedPgResultOid(fieldOids[idx]);
      if (badType) {
        throw new Error(
          `Column '${fieldNames[idx]}' has unsupported Postgres type '${badType}' for live queries (cast it to ::text if needed)`,
        );
      }
    }

    const pgTypes = fieldOids.map(pgOidToTypeName);
    const rows: unknown[][] = res.rows.map((rawRow) =>
      rawRow.map((cell, idx) =>
        encodePgTextValue(pgTypes[idx] ?? "text", cell === null ? null : String(cell)),
      ),
    );

    if (options?.columns && options.columns.length !== fieldNames.length) {
      throw new Error(
        `Column descriptor mismatch: expected ${options.columns.length} columns but Postgres returned ${fieldNames.length}.`,
      );
    }

    const columns: ColumnDescriptor[] = options?.columns
      ? options.columns.map((c, idx) => ({
          ...c,
          index: idx,
          pgType: c.pgType || pgTypes[idx] || "text",
        }))
      : fieldNames.map((name, idx) => ({
          index: idx,
          path: [name],
          pgType: pgTypes[idx] ?? "text",
        }));

    return { rows, columns, fieldNames, fieldOids };
  } finally {
    try {
      await client.query("ROLLBACK");
    } catch {
      // Ignore rollback errors on broken connections; release still cleans up.
    }
    client.release();
  }
}

/**
 * Resolves user-supplied PK names/indices into both numeric column indices (for `@pgliven/client`)
 * and string specifiers (for the Rust server's `TicketPayload.pk`).
 */
export function resolvePkIndices(
  pk: readonly (string | number)[] | undefined,
  columns: readonly ColumnDescriptor[],
  fieldNames: readonly string[],
): { pkIndices: number[]; pkTicketSpec: string[] } {
  if (!pk || pk.length === 0) {
    return { pkIndices: [], pkTicketSpec: [] };
  }

  const pkIndices: number[] = [];
  const pkTicketSpec: string[] = [];

  for (const entry of pk) {
    if (typeof entry === "number") {
      if (entry < 0 || entry >= columns.length) {
        throw new Error(`PK column index ${entry} out of range (0..${columns.length - 1})`);
      }
      pkIndices.push(entry);
      pkTicketSpec.push(String(entry));
      continue;
    }

    let idx = columns.findIndex(
      (c) => c.path.join(".") === entry || (c.path.length === 1 && c.path[0] === entry),
    );
    if (idx === -1) {
      idx = fieldNames.indexOf(entry);
    }
    if (idx === -1) {
      throw new Error(
        `PK column '${entry}' not found in result columns [${columns.map((c) => c.path.join(".")).join(", ")}]`,
      );
    }
    pkIndices.push(idx);
    pkTicketSpec.push(String(idx));
  }

  return { pkIndices, pkTicketSpec };
}

/**
 * Executes a live query against a `pg.Pool`, hashes its canonical rows, mints an encrypted
 * Watch Ticket, and returns a JSON-safe, RSC-safe `{ rows, data, liveToken, expiresAt, columns, pk }`.
 */
export async function runLivePgQuery<T = Record<string, unknown>>(
  server: PGLivenServerClient,
  pool: PgConnectable | Pool,
  sql: string,
  params: readonly unknown[] = [],
  options?: LiveQueryOptions & { columns?: ColumnDescriptor[] },
): Promise<LiveQueryEnvelope<T>> {
  // Format params ONCE and pass the exact same strings to both node-pg and the encrypted ticket!
  const formattedParams = params.map(formatParamForTicket);

  const exec = await executeCanonicalQuery(pool, sql, formattedParams, {
    rls: options?.rls,
    columns: options?.columns,
    statementTimeoutMs: options?.statementTimeoutMs,
    maxQueryRows: options?.maxQueryRows,
  });

  const hash = await canonicalHashRows(exec.rows);
  const { pkIndices, pkTicketSpec } = resolvePkIndices(
    options?.pk,
    exec.columns,
    exec.fieldNames,
  );

  const { token: liveToken, expiresAt } = await server.createTicketWithMeta({
    sql,
    params: formattedParams,
    pk: pkTicketSpec,
    hash,
    rls: options?.rls,
    tags: options?.tags ?? [],
    ...(options?.maxQueryRows !== undefined ? { maxRows: Math.floor(options.maxQueryRows) } : {}),
    ttlSecs: options?.ttlSecs,
  });

  return createLiveEnvelope<T>({
    rows: exec.rows,
    liveToken,
    expiresAt,
    columns: exec.columns,
    pk: pkIndices,
    url: server.publicUrl,
  });
}
