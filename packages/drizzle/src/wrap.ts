import type { PGLivenServerClient, PokeOptions } from "@pgliven/core";
import { isWriteSql } from "@pgliven/pg";

export interface WrapDrizzleOptions {
  /** Optional hook returning `PokeOptions` (e.g. Next.js `after()` / Cloudflare `waitUntil`). */
  getPokeOptions?: () => PokeOptions | undefined;
}

const WRITE_BUILDER_METHODS = new Set(["insert", "update", "delete"]);

function tryExtractSqlFromDrizzleArg(arg: unknown): string | null {
  if (typeof arg === "string") return arg;
  if (arg && typeof arg === "object") {
    if ("toSQL" in arg && typeof (arg as { toSQL?: unknown }).toSQL === "function") {
      try {
        const res = (arg as { toSQL: () => { sql?: string } }).toSQL();
        if (typeof res?.sql === "string") return res.sql;
      } catch {
        // ignore
      }
    }
    if ("queryChunks" in arg && Array.isArray((arg as { queryChunks?: unknown[] }).queryChunks)) {
      const chunks = (arg as { queryChunks: unknown[] }).queryChunks;
      const text = chunks
        .map((c) =>
          c && typeof c === "object" && "value" in c && Array.isArray((c as { value: unknown[] }).value)
            ? (c as { value: string[] }).value.join("")
            : "",
        )
        .join(" ");
      if (text.trim()) return text;
    }
  }
  return null;
}

/**
 * Wraps a Drizzle `node-postgres` database instance so writes automatically notify PGLiven (`POST /poke`)
 * strictly after they succeed/commit:
 * - `db.insert(...)`, `db.update(...)`, `db.delete(...)`, `db.with(...).insert/update/delete`: pokes right after the write resolves.
 * - `db.execute(...)`: pokes only when the executed SQL is a write (never pokes on `SELECT`).
 * - `db.transaction(async (tx) => ...)`: suppresses intermediate pokes and fires **one** poke strictly after `COMMIT`
 *   (and **zero** pokes if the transaction throws / rolls back!).
 */
export function wrapDrizzleDb<TDb extends object>(
  server: PGLivenServerClient,
  db: TDb,
  options?: WrapDrizzleOptions,
): TDb {
  const firePoke = () => {
    try {
      void server.poke(options?.getPokeOptions?.()).catch(() => undefined);
    } catch {
      // Never throw or produce an unhandled rejection from a best-effort poke nudge.
    }
  };

  function wrapBuilder<T>(builder: T): T {
    if (!builder || typeof builder !== "object") {
      return builder;
    }
    let poked = false;
    return new Proxy(builder as object, {
      get(target, prop, receiver) {
        if (prop === "then") {
          const origThen = Reflect.get(target, "then", target);
          if (typeof origThen !== "function") return origThen;
          return function wrappedThen(
            onFulfilled?: (val: unknown) => unknown,
            onRejected?: (err: unknown) => unknown,
          ) {
            return origThen.call(
              target,
              (val: unknown) => {
                if (!poked) {
                  poked = true;
                  firePoke();
                }
                return onFulfilled ? onFulfilled(val) : val;
              },
              onRejected,
            );
          };
        }
        const value = Reflect.get(target, prop, receiver);
        if (typeof value === "function") {
          return function wrappedChainedMethod(this: unknown, ...args: unknown[]) {
            const next = value.apply(target, args);
            if (next === target) return receiver;
            if (next && typeof next === "object" && "then" in next) {
              return wrapBuilder(next);
            }
            return next;
          };
        }
        return value;
      },
    }) as T;
  }

  return new Proxy(db, {
    get(target, prop, receiver) {
      if (prop === "transaction") {
        const origTx = Reflect.get(target, "transaction", target);
        if (typeof origTx !== "function") return origTx;
        return async function wrappedTransaction(...args: unknown[]) {
          const result = await origTx.apply(target, args);
          firePoke();
          return result;
        };
      }

      if (prop === "with") {
        const origWith = Reflect.get(target, "with", target);
        if (typeof origWith !== "function") return origWith;
        return function wrappedWith(...args: unknown[]) {
          const withObj = origWith.apply(target, args);
          if (!withObj || typeof withObj !== "object") return withObj;
          return new Proxy(withObj as object, {
            get(wt, wp, wr) {
              if (typeof wp === "string" && WRITE_BUILDER_METHODS.has(wp)) {
                const fn = Reflect.get(wt, wp, wt);
                if (typeof fn === "function") {
                  return (...wargs: unknown[]) => wrapBuilder(fn.apply(wt, wargs));
                }
              }
              const v = Reflect.get(wt, wp, wr);
              return typeof v === "function" ? v.bind(wt) : v;
            },
          });
        };
      }

      if (prop === "execute") {
        const origExec = Reflect.get(target, "execute", target);
        if (typeof origExec !== "function") return origExec;
        return function wrappedExecute(...args: unknown[]) {
          const sqlText = tryExtractSqlFromDrizzleArg(args[0]);
          const res = origExec.apply(target, args);
          if (sqlText !== null && !isWriteSql(sqlText)) {
            return res;
          }
          return wrapBuilder(res);
        };
      }

      if (typeof prop === "string" && WRITE_BUILDER_METHODS.has(prop)) {
        const origFn = Reflect.get(target, prop, target);
        if (typeof origFn !== "function") return origFn;
        return function wrappedWriteStart(...args: unknown[]) {
          const builder = origFn.apply(target, args);
          return wrapBuilder(builder);
        };
      }

      const value = Reflect.get(target, prop, receiver);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
}
