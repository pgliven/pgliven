import {
  createPGLivenServer,
  toLiveResponse,
  type AnyLiveQueryEnvelope,
  type LiveQueryEnvelope,
  type PGLivenServerClient,
  type PGLivenServerConfig,
  type PokeOptions,
  type RenewOptions,
} from "@pgliven/core";
import {
  runLivePgQuery,
  type LiveQueryOptions,
  type PgConnectable,
} from "@pgliven/pg";

import {
  assertSupportedDrizzleQuery,
  extractDrizzleColumns,
  type DrizzleSelectQueryLike,
} from "./fields.js";
import { wrapDrizzleDb, type WrapDrizzleOptions } from "./wrap.js";

export { assertSupportedDrizzleQuery, extractDrizzleColumns, wrapDrizzleDb };
export { toLiveResponse, toWireEnvelope } from "@pgliven/core";
export type { DrizzleSelectQueryLike, WrapDrizzleOptions };
export type {
  AnyLiveQueryEnvelope,
  ColumnDescriptor,
  LiveQueryEnvelope,
  RlsContext,
  WireLiveQueryEnvelope,
} from "@pgliven/core";

export interface DrizzlePGLivenConfig extends PGLivenServerConfig {
  /** Default `pg.Pool` used to execute canonical read-only SQL queries. */
  pool?: PgConnectable;
}

export interface DrizzleLiveQueryOptions extends LiveQueryOptions {
  /** Override pool (falls back to `config.pool` or `query.session.client` if available). */
  pool?: PgConnectable;
}

/** Extracts the typed row element type `T` from a Drizzle `PromiseLike<T[]>` query builder. */
export type InferDrizzleRow<Q> = Q extends PromiseLike<Array<infer Row>> ? Row : Record<string, unknown>;

export interface DrizzlePGLivenClient {
  readonly server: PGLivenServerClient;
  /**
   * Executes a Drizzle `db.select().from(...)` query through PGLiven's canonical read-only Postgres path,
   * computes the exact SSR hash, mints an encrypted Watch Ticket, and returns a JSON-safe, RSC-safe
   * `{ rows, data, liveToken, expiresAt, columns, pk }`.
   */
  query<Q extends DrizzleSelectQueryLike & PromiseLike<unknown[]>>(
    drizzleQuery: Q,
    options?: DrizzleLiveQueryOptions,
  ): Promise<LiveQueryEnvelope<InferDrizzleRow<Q>>>;
  /** Serializes an envelope as a compact, BigInt-safe JSON `Response` with `Cache-Control: no-store`. */
  json<T>(envelope: AnyLiveQueryEnvelope<T>, init?: ResponseInit): Response;
  /**
   * Wraps a Drizzle `db` instance so writes & committed transactions automatically call `POST /poke`.
   */
  wrap<TDb extends object>(db: TDb, options?: WrapDrizzleOptions): TDb;
  poke(opts?: PokeOptions): Promise<void>;
  renew(oldToken: string, opts?: RenewOptions): Promise<string>;
  renewWithMeta(oldToken: string, opts?: RenewOptions): Promise<{ liveToken: string; expiresAt: number }>;
  revoke(tags: string[], ttlSecs?: number): Promise<void>;
}

function tryExtractPoolFromDrizzleObj(obj: unknown): PgConnectable | undefined {
  if (!obj || typeof obj !== "object") return undefined;
  const direct = (obj as { $client?: unknown }).$client;
  if (
    direct &&
    typeof direct === "object" &&
    "connect" in direct &&
    typeof (direct as PgConnectable).connect === "function"
  ) {
    return direct as PgConnectable;
  }
  const session = (obj as { session?: { client?: unknown } }).session;
  const client = session?.client;
  if (
    client &&
    typeof client === "object" &&
    "connect" in client &&
    typeof (client as PgConnectable).connect === "function"
  ) {
    return client as PgConnectable;
  }
  return undefined;
}

/**
 * Creates a PGLiven helper tailored for Drizzle ORM (`drizzle-orm/node-postgres`).
 *
 * Simple 1-line setup (reads `PGLIVEN_URL` and `PGLIVEN_SECRET`/`PGLIVEN_TICKET_KEYS` from env automatically):
 * ```ts
 * export const pgliven = createPGLiven(rawDb);
 * export const db = pgliven.wrap(rawDb);
 * ```
 * Or pass an explicit config object `{ pool, url, ticketKeys, adminSecret }`.
 */
export function createPGLiven(
  dbOrConfig: DrizzlePGLivenConfig | { $client?: unknown; session?: unknown } = {},
): DrizzlePGLivenClient {
  const extractedPool = tryExtractPoolFromDrizzleObj(dbOrConfig);
  const config: DrizzlePGLivenConfig = extractedPool
    ? { pool: extractedPool }
    : (dbOrConfig as DrizzlePGLivenConfig);

  const server = createPGLivenServer(config);
  const defaultPool = config.pool;

  return {
    server,
    async query<Q extends DrizzleSelectQueryLike & PromiseLike<unknown[]>>(
      drizzleQuery: Q,
      options?: DrizzleLiveQueryOptions,
    ): Promise<LiveQueryEnvelope<InferDrizzleRow<Q>>> {
      assertSupportedDrizzleQuery(drizzleQuery);

      const targetPool =
        options?.pool ?? defaultPool ?? tryExtractPoolFromDrizzleObj(drizzleQuery);
      if (!targetPool) {
        throw new Error(
          "createPGLiven.query() could not find a `pg.Pool`. Pass `db` or `{ pool }` to `createPGLiven(...)`, or pass `options.pool`.",
        );
      }

      const { sql, params } = drizzleQuery.toSQL();
      const meta = extractDrizzleColumns(drizzleQuery);
      const pk =
        options?.pk !== undefined
          ? options.pk
          : meta.autoPkIndices.length > 0
            ? meta.autoPkIndices
            : undefined;

      return runLivePgQuery<InferDrizzleRow<Q>>(server, targetPool, sql, params, {
        ...options,
        pk,
        columns: meta.columns.length > 0 ? meta.columns : undefined,
      });
    },
    json: (envelope, init) => toLiveResponse(envelope, init),
    wrap<TDb extends object>(db: TDb, options?: WrapDrizzleOptions): TDb {
      return wrapDrizzleDb(server, db, options);
    },
    poke: (opts) => server.poke(opts),
    renew: (oldToken, opts) => server.renew(oldToken, opts),
    renewWithMeta: (oldToken, opts) => server.renewWithMeta(oldToken, opts),
    revoke: (tags, ttlSecs) => server.revoke(tags, ttlSecs),
  };
}
