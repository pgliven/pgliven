import type { PGLivenServerClient, PokeOptions } from "@pgliven/core";
import type { Pool, PoolClient } from "pg";

const LEADING_COMMENT_RE = /^(?:\s|--[^\n]*\n|\/\*[\s\S]*?\*\/)*/;
const WRITE_STMT_RE = /^(?:INSERT|UPDATE|DELETE|MERGE|TRUNCATE|DO|CALL)\b/i;
const CTE_WRITE_RE = /^WITH\b[\s\S]*?\b(?:INSERT|UPDATE|DELETE|MERGE)\b/i;
const BEGIN_RE = /^(?:BEGIN|START\s+TRANSACTION)\b/i;
const COMMIT_RE = /^(?:COMMIT|END)\b/i;
const ROLLBACK_RE = /^(?:ROLLBACK|ABORT)\b(?!\s+TO\b)/i;

function extractSqlText(queryArg: unknown): string {
  if (typeof queryArg === "string") return queryArg;
  if (queryArg && typeof queryArg === "object" && "text" in queryArg) {
    const text = (queryArg as { text?: unknown }).text;
    if (typeof text === "string") return text;
  }
  return "";
}

/** Classifies whether a SQL statement mutates Postgres data. */
export function isWriteSql(sql: string): boolean {
  const stripped = sql.replace(LEADING_COMMENT_RE, "");
  return WRITE_STMT_RE.test(stripped) || CTE_WRITE_RE.test(stripped);
}

function classifyTxControl(sql: string): "begin" | "commit" | "rollback" | null {
  const stripped = sql.replace(LEADING_COMMENT_RE, "");
  if (BEGIN_RE.test(stripped)) return "begin";
  if (COMMIT_RE.test(stripped)) return "commit";
  if (ROLLBACK_RE.test(stripped)) return "rollback";
  return null;
}

export interface WrapPgOptions {
  /** Optional hook returning `PokeOptions` (e.g. Next.js `after()` / Cloudflare `waitUntil`). */
  getPokeOptions?: () => PokeOptions | undefined;
}

/**
 * Wraps a `node-postgres` `Pool` so writes automatically notify the PGLiven server (`POST /poke`)
 * strictly AFTER they commit:
 * - Single statements via `pool.query(...)`: pokes right after write resolves.
 * - Explicit transactions via `pool.connect()`: defers poke until `COMMIT`, skips on `ROLLBACK`/`ABORT`.
 */
export function wrapPgPool<P extends Pool>(
  server: PGLivenServerClient,
  pool: P,
  options?: WrapPgOptions,
): P {
  const firePoke = () => {
    try {
      void server.poke(options?.getPokeOptions?.()).catch(() => undefined);
    } catch {
      // Never throw or produce an unhandled rejection from a best-effort poke nudge.
    }
  };

  function wrapClient(client: PoolClient): PoolClient {
    let inTx = false;
    let sawWriteInTx = false;

    return new Proxy(client, {
      get(target, prop, receiver) {
        if (prop === "release") {
          return function wrappedRelease(this: unknown, ...args: unknown[]) {
            inTx = false;
            sawWriteInTx = false;
            return Reflect.apply(target.release, target, args);
          };
        }
        if (prop === "query") {
          return function wrappedClientQuery(this: unknown, ...args: unknown[]) {
            const sql = extractSqlText(args[0]);
            const txCtrl = classifyTxControl(sql);
            const isWrite = isWriteSql(sql);

            const result = Reflect.apply(target.query, target, args);
            if (result && typeof (result as PromiseLike<unknown>).then === "function") {
              return (result as Promise<unknown>).then((val) => {
                if (txCtrl === "begin") {
                  inTx = true;
                  sawWriteInTx = false;
                } else if (txCtrl === "commit") {
                  const shouldPoke = sawWriteInTx;
                  inTx = false;
                  sawWriteInTx = false;
                  if (shouldPoke) firePoke();
                } else if (txCtrl === "rollback") {
                  inTx = false;
                  sawWriteInTx = false;
                } else if (isWrite) {
                  if (inTx) {
                    sawWriteInTx = true;
                  } else {
                    firePoke();
                  }
                }
                return val;
              });
            }
            return result;
          };
        }
        const value = Reflect.get(target, prop, receiver);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
  }

  return new Proxy(pool, {
    get(target, prop, receiver) {
      if (prop === "query") {
        return function wrappedPoolQuery(this: unknown, ...args: unknown[]) {
          const sql = extractSqlText(args[0]);
          const isWrite = isWriteSql(sql);
          const result = Reflect.apply(target.query, target, args);
          if (isWrite && result && typeof (result as PromiseLike<unknown>).then === "function") {
            return (result as Promise<unknown>).then((val) => {
              firePoke();
              return val;
            });
          }
          return result;
        };
      }
      if (prop === "connect") {
        return function wrappedConnect(this: unknown, ...args: unknown[]) {
          const result = Reflect.apply(target.connect, target, args);
          if (result && typeof (result as PromiseLike<unknown>).then === "function") {
            return (result as Promise<PoolClient>).then((client) => wrapClient(client));
          }
          return result;
        };
      }
      const value = Reflect.get(target, prop, receiver);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
}
