import {
  createPGLivenServer,
  toLiveResponse,
  toWireEnvelope,
  type AnyLiveQueryEnvelope,
  type LiveQueryEnvelope,
  type PGLivenServerClient,
  type PGLivenServerConfig,
  type PokeOptions,
  type RenewHandlerFactory,
  type RenewOptions,
  type WireLiveQueryEnvelope,
} from "@pgliven/core";
import {
  runLivePgQuery,
  type LiveQueryOptions,
  type PgConnectable,
} from "@pgliven/pg";

import {
  assertSupportedDrizzleQuery,
  extractDrizzleColumns,
  isDrizzleRelationalQuery,
  type DrizzleLiveQueryLike,
  type DrizzleRelationalQueryLike,
  type DrizzleSelectQueryLike,
} from "./fields.js";
import {
  adaptPostgresJsClient,
  isPostgresJsClient,
  type PostgresJsSqlLike,
} from "./postgres-js.js";
import { wrapDrizzleDb, type WrapDrizzleOptions } from "./wrap.js";

export {
  adaptPostgresJsClient,
  assertSupportedDrizzleQuery,
  extractDrizzleColumns,
  isDrizzleRelationalQuery,
  isPostgresJsClient,
  wrapDrizzleDb,
};
export {
  createRenewAdapter,
  createRenewHandlers,
  eventRenewAdapter,
  executeRenewRequest,
  fastifyRenewAdapter,
  fetchRenewAdapter,
  honoRenewAdapter,
  nodeRenewAdapter,
  toLiveResponse,
  toWireEnvelope,
} from "@pgliven/core";
export type {
  DrizzleLiveQueryLike,
  DrizzleRelationalQueryLike,
  DrizzleSelectQueryLike,
  PostgresJsSqlLike,
  WrapDrizzleOptions,
};
export type {
  AnyLiveQueryEnvelope,
  ColumnDescriptor,
  FastifyReplyLike,
  FastifyRequestLike,
  HonoContextLike,
  LiveQueryEnvelope,
  NodeReqLike,
  NodeResLike,
  RelationDescriptor,
  RenewAuthorizeContext,
  RenewAuthorizeDecision,
  RenewErrorBody,
  RenewErrorCode,
  RenewFrameworkAdapter,
  RenewHandlerFactory,
  RenewHandlerOptions,
  RenewHttpResult,
  RenewHttpStatus,
  RenewRawInput,
  RenewSuccessBody,
  RequestEventLike,
  RlsContext,
  WireLiveQueryEnvelope,
} from "@pgliven/core";

export interface DrizzlePGLivenConfig extends PGLivenServerConfig {
  /** Default `pg.Pool` or `postgres.js` client used to execute canonical read-only SQL queries. */
  pool?: PgConnectable | PostgresJsSqlLike;
}

export interface DrizzleLiveQueryOptions extends LiveQueryOptions {
  /** Override pool/client (falls back to `config.pool` or `query.session.client` if available). */
  pool?: PgConnectable | PostgresJsSqlLike;
}

/** Extracts the typed row element type `T` from Drizzle `select()`, `findMany()`, or `findFirst()` builders. */
export type InferDrizzleRow<Q> = Q extends PromiseLike<Array<infer Row>>
  ? Row
  : Q extends PromiseLike<infer MaybeRow>
    ? NonNullable<MaybeRow>
    : Record<string, unknown>;

export interface DrizzlePGLivenClient {
  readonly server: PGLivenServerClient;
  /**
   * Executes a Drizzle query (`db.select().from(...)`, `db.query.*.findMany()`, or `db.query.*.findFirst()`)
   * through PGLiven's canonical read-only Postgres path, computes the exact SSR hash, mints an encrypted
   * Watch Ticket, and returns a JSON-safe, RSC-safe `{ rows, data, liveToken, expiresAt, columns, pk, url }`.
   */
  query<Q extends DrizzleLiveQueryLike & PromiseLike<unknown>>(
    drizzleQuery: Q,
    options?: DrizzleLiveQueryOptions,
  ): Promise<LiveQueryEnvelope<InferDrizzleRow<Q>>>;
  /** Serializes an envelope as a compact, BigInt-safe JSON `Response` with `Cache-Control: no-store`. */
  json<T>(envelope: AnyLiveQueryEnvelope<T>, init?: ResponseInit): Response;
  /**
   * Strips hydrated `data` and returns the compact, JSON-safe `WireLiveQueryEnvelope<T>`.
   * Ideal for typed RPC frameworks like Hono (`c.header("Cache-Control", "no-store"); return c.json(pgliven.wire(env))`).
   */
  wire<T>(envelope: AnyLiveQueryEnvelope<T>): WireLiveQueryEnvelope<T>;
  /**
   * Wraps a Drizzle `db` instance (`node-postgres` or `postgres.js`) so writes & committed
   * transactions automatically call `POST /poke`.
   */
  wrap<TDb extends object>(db: TDb, options?: WrapDrizzleOptions): TDb;
  poke(opts?: PokeOptions): Promise<void>;
  renew(oldToken: string, opts?: RenewOptions): Promise<string>;
  renewWithMeta(oldToken: string, opts?: RenewOptions): Promise<{ liveToken: string; expiresAt: number }>;
  /**
   * Drop-in HTTP route helper for `POST /api/pgliven/renew`:
   * - `pgliven.renewHandler(opts)` -> Web Fetch API (`Next.js App Router`, `Vite+`, `TanStack Start`, `Workers`, `Bun`, `Deno`)
   * - `pgliven.renewHandler.hono(opts)` -> native Hono `(c) => Response`
   * - `pgliven.renewHandler.node(opts)` -> native Node `http` / Express / Next.js Pages Router `(req, res) => void`
   * - `pgliven.renewHandler.fastify(opts)` -> native Fastify `(request, reply) => ...`
   * - `pgliven.renewHandler.event(opts)` -> SvelteKit / Astro / React Router / Remix `({ request }) => Response`
   * - `pgliven.renewHandler.custom(adapter, opts)` -> plug in any custom `RenewFrameworkAdapter`
   */
  readonly renewHandler: RenewHandlerFactory;
  revoke(tags: string[], ttlSecs?: number): Promise<void>;
}

function toPgConnectable(candidate: unknown): PgConnectable | undefined {
  if (!candidate) return undefined;
  if (
    typeof candidate === "object" &&
    "connect" in candidate &&
    typeof (candidate as PgConnectable).connect === "function"
  ) {
    return candidate as PgConnectable;
  }
  if (isPostgresJsClient(candidate)) {
    return adaptPostgresJsClient(candidate);
  }
  return undefined;
}

function tryExtractPoolFromDrizzleObj(obj: unknown): PgConnectable | undefined {
  if (!obj) return undefined;
  const directSelf = toPgConnectable(obj);
  if (directSelf) return directSelf;
  if (typeof obj !== "object") return undefined;

  const direct = toPgConnectable((obj as { $client?: unknown }).$client);
  if (direct) return direct;

  const session = (obj as { session?: { client?: unknown } }).session;
  return toPgConnectable(session?.client);
}

/**
 * Creates a PGLiven helper tailored for Drizzle ORM (`drizzle-orm/node-postgres` and `drizzle-orm/postgres-js`).
 *
 * Simple 1-line setup (reads `PGLIVEN_URL` and `PGLIVEN_SECRET` from env automatically):
 * ```ts
 * export const pgliven = createPGLiven(rawDb);
 * export const db = pgliven.wrap(rawDb);
 * ```
 * Or pass an explicit config object `{ pool, url, secret, publicUrl }`.
 */
export function createPGLiven(
  dbOrConfig: DrizzlePGLivenConfig | PostgresJsSqlLike | { $client?: unknown; session?: unknown } = {},
): DrizzlePGLivenClient {
  const extractedPool = tryExtractPoolFromDrizzleObj(dbOrConfig);
  const config: DrizzlePGLivenConfig = extractedPool
    ? { pool: extractedPool }
    : (dbOrConfig as DrizzlePGLivenConfig);

  const server = createPGLivenServer(config);
  const defaultPool = toPgConnectable(config.pool);

  return {
    server,
    async query<Q extends DrizzleLiveQueryLike & PromiseLike<unknown>>(
      drizzleQuery: Q,
      options?: DrizzleLiveQueryOptions,
    ): Promise<LiveQueryEnvelope<InferDrizzleRow<Q>>> {
      assertSupportedDrizzleQuery(drizzleQuery);

      const targetPool =
        toPgConnectable(options?.pool) ?? defaultPool ?? tryExtractPoolFromDrizzleObj(drizzleQuery);
      if (!targetPool) {
        throw new Error(
          "createPGLiven.query() could not find a Postgres client (`pg.Pool` or `postgres.js`). Pass `db` or `{ pool }` to `createPGLiven(...)`, or pass `options.pool`.",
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
        pool: undefined,
        pk,
        columns: meta.columns.length > 0 ? meta.columns : undefined,
      } as LiveQueryOptions & { columns?: import("@pgliven/core").ColumnDescriptor[] });
    },
    json: (envelope, init) => toLiveResponse(envelope, init),
    wire: (envelope) => toWireEnvelope(envelope),
    wrap<TDb extends object>(db: TDb, options?: WrapDrizzleOptions): TDb {
      return wrapDrizzleDb(server, db, options);
    },
    poke: (opts) => server.poke(opts),
    renew: (oldToken, opts) => server.renew(oldToken, opts),
    renewWithMeta: (oldToken, opts) => server.renewWithMeta(oldToken, opts),
    renewHandler: server.renewHandler,
    revoke: (tags, ttlSecs) => server.revoke(tags, ttlSecs),
  };
}
