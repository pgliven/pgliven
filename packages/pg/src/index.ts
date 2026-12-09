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
import type { Pool } from "pg";

import {
  executeCanonicalQuery,
  resolvePkIndices,
  runLivePgQuery,
  type CanonicalExecOptions,
  type CanonicalExecResult,
  type LiveQueryOptions,
  type PgConnectable,
} from "./execute.js";
import { isWriteSql, wrapPgPool, type WrapPgOptions } from "./wrap.js";

export {
  executeCanonicalQuery,
  isWriteSql,
  resolvePkIndices,
  runLivePgQuery,
  wrapPgPool,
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
  CanonicalExecOptions,
  CanonicalExecResult,
  LiveQueryOptions,
  PgConnectable,
  WrapPgOptions,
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

export interface PGLivenConfig extends PGLivenServerConfig {
  /** Default `pg.Pool` used by `pgliven.query(sql, params, opts)` when no pool is passed explicitly. */
  pool?: Pool;
}

export interface PGLivenClient {
  readonly server: PGLivenServerClient;
  /** Runs a live SQL query against the configured (or provided) `pg.Pool`. */
  query<T = Record<string, unknown>>(
    sql: string,
    params?: readonly unknown[],
    options?: LiveQueryOptions & { pool?: PgConnectable },
  ): Promise<LiveQueryEnvelope<T>>;
  /** Serializes an envelope as a compact, BigInt-safe JSON `Response` with `Cache-Control: no-store`. */
  json<T>(envelope: AnyLiveQueryEnvelope<T>, init?: ResponseInit): Response;
  /**
   * Strips hydrated `data` and returns the compact, JSON-safe `WireLiveQueryEnvelope<T>`.
   * Ideal for typed RPC frameworks like Hono (`c.header("Cache-Control", "no-store"); return c.json(pgliven.wire(env))`).
   */
  wire<T>(envelope: AnyLiveQueryEnvelope<T>): WireLiveQueryEnvelope<T>;
  /** Wraps a `pg.Pool` so writes automatically call `POST /poke` strictly after commit. */
  wrap<P extends Pool>(pool: P, options?: WrapPgOptions): P;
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

function isPoolInstance(x: unknown): x is Pool {
  return (
    x !== null &&
    typeof x === "object" &&
    "connect" in x &&
    typeof (x as Pool).connect === "function" &&
    "query" in x &&
    typeof (x as Pool).query === "function"
  );
}

/**
 * Creates a PGLiven helper for `node-postgres` (`pg`).
 *
 * Simple usage (reads `PGLIVEN_URL`, `PGLIVEN_SECRET` / `PGLIVEN_TICKET_KEYS` from env automatically):
 * ```ts
 * const pgliven = createPGLiven(pool);
 * ```
 * Or pass an explicit config object `{ pool, url, ticketKeys, adminSecret }`.
 */
export function createPGLiven(poolOrConfig: Pool | PGLivenConfig = {}): PGLivenClient {
  const config: PGLivenConfig = isPoolInstance(poolOrConfig)
    ? { pool: poolOrConfig }
    : poolOrConfig;
  const server = createPGLivenServer(config);
  const defaultPool = config.pool;

  return {
    server,
    async query<T = Record<string, unknown>>(
      sql: string,
      params: readonly unknown[] = [],
      options?: LiveQueryOptions & { pool?: PgConnectable },
    ): Promise<LiveQueryEnvelope<T>> {
      const targetPool = options?.pool ?? defaultPool;
      if (!targetPool) {
        throw new Error("createPGLiven.query() requires either `pool` in config or `options.pool`");
      }
      return runLivePgQuery<T>(server, targetPool, sql, params, options);
    },
    json: (envelope, init) => toLiveResponse(envelope, init),
    wire: (envelope) => toWireEnvelope(envelope),
    wrap<P extends Pool>(pool: P, options?: WrapPgOptions): P {
      return wrapPgPool(server, pool, options);
    },
    poke: (opts) => server.poke(opts),
    renew: (oldToken, opts) => server.renew(oldToken, opts),
    renewWithMeta: (oldToken, opts) => server.renewWithMeta(oldToken, opts),
    renewHandler: server.renewHandler,
    revoke: (tags, ttlSecs) => server.revoke(tags, ttlSecs),
  };
}
