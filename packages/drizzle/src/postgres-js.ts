import type { PgConnectable } from "@pgliven/pg";
import type { PoolClient } from "pg";

const UTF8_DECODER = new TextDecoder("utf-8");

interface PostgresJsRawResult extends Array<Array<Uint8Array | null>> {
  columns?: Array<{ name: string; type: number }>;
}

interface PostgresJsPendingQuery extends PromiseLike<unknown> {
  raw(): Promise<PostgresJsRawResult>;
}

interface PostgresJsReserved {
  unsafe(
    query: string,
    parameters?: unknown[],
    options?: { prepare?: boolean; simple?: boolean },
  ): PostgresJsPendingQuery;
  release(): void;
}

/** Minimal duck-typed interface matching a `postgres` (`postgres.js`) client instance. */
export interface PostgresJsSqlLike {
  reserve(): Promise<PostgresJsReserved>;
  unsafe(
    query: string,
    parameters?: unknown[],
    options?: { prepare?: boolean; simple?: boolean },
  ): PostgresJsPendingQuery;
}

export function isPostgresJsClient(obj: unknown): obj is PostgresJsSqlLike {
  return (
    typeof obj === "function" &&
    "reserve" in obj &&
    typeof (obj as { reserve?: unknown }).reserve === "function" &&
    "unsafe" in obj &&
    typeof (obj as { unsafe?: unknown }).unsafe === "function"
  );
}

/**
 * Adapts a `postgres` (`postgres.js`) client into PGLiven's `PgConnectable` interface:
 * - Pins a single connection via `sql.reserve()` for `BEGIN TRANSACTION READ ONLY ... ROLLBACK`.
 * - Forces Postgres Extended Query protocol (`{ prepare: false, simple: false }`), blocking
 *   param-less multi-statement injection AND remaining 100% PgBouncer / Neon `-pooler` safe.
 * - Uses `.raw()` to read exact Postgres wire-text bytes without JS type coercion so canonical
 *   SSR hashes match the Rust server byte-for-byte.
 */
export function adaptPostgresJsClient(sql: PostgresJsSqlLike): PgConnectable {
  return {
    async connect(): Promise<PoolClient> {
      const reserved = await sql.reserve();
      let released = false;

      const clientLike = {
        async query(
          textOrConfig: string | { text: string; values?: unknown[]; rowMode?: string },
          valuesArg?: unknown[],
        ) {
          const isConfig = typeof textOrConfig === "object" && textOrConfig !== null;
          const text = isConfig ? textOrConfig.text : textOrConfig;
          const values = isConfig ? (textOrConfig.values ?? []) : (valuesArg ?? []);
          const wantsRawArray = isConfig && textOrConfig.rowMode === "array";

          const pending = reserved.unsafe(text, values, {
            prepare: false,
            simple: false,
          });

          if (!wantsRawArray) {
            await pending;
            return { rows: [], fields: [] };
          }

          const raw = await pending.raw();
          const fields = (raw.columns ?? []).map((col) => ({
            name: col.name,
            dataTypeID: col.type,
          }));
          const rows = Array.from(raw, (row) =>
            row.map((cell) =>
              cell === null || cell === undefined ? null : UTF8_DECODER.decode(cell),
            ),
          );
          return { rows, fields };
        },
        release() {
          if (!released) {
            released = true;
            reserved.release();
          }
        },
      };

      return clientLike as unknown as PoolClient;
    },
  };
}
