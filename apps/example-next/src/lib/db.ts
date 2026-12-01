import { createPGLiven, type DrizzlePGLivenClient } from "@pgliven/drizzle";
import { drizzle, type NodePgDatabase } from "drizzle-orm/node-postgres";
import { after } from "next/server";
import { Pool } from "pg";

function requireDatabaseUrl(): string {
  const url = process.env.DATABASE_URL?.trim();
  if (!url) {
    throw new Error(
      "Missing DATABASE_URL. Copy apps/example-next/.env.example to .env.local (run `npx pgliven keygen` for PGLIVEN_SECRET).",
    );
  }
  return url;
}

const globalForDb = globalThis as unknown as {
  __pglivenDemoPool?: Pool;
  __pglivenDemoPGLiven?: DrizzlePGLivenClient;
  __pglivenDemoDb?: NodePgDatabase;
  __pglivenDemoSeeded?: Promise<void>;
};

/** Lazily initialized so `next build` succeeds without runtime DB/secret env vars. */
export function getPool(): Pool {
  if (!globalForDb.__pglivenDemoPool) {
    globalForDb.__pglivenDemoPool = new Pool({ connectionString: requireDatabaseUrl() });
  }
  return globalForDb.__pglivenDemoPool;
}

export function getPGLiven(): DrizzlePGLivenClient {
  if (!globalForDb.__pglivenDemoPGLiven) {
    const rawDb = drizzle(getPool());
    // Reads PGLIVEN_URL and PGLIVEN_SECRET (or PGLIVEN_TICKET_KEYS + PGLIVEN_ADMIN_SECRET) from env.
    globalForDb.__pglivenDemoPGLiven = createPGLiven(rawDb);
    globalForDb.__pglivenDemoDb = globalForDb.__pglivenDemoPGLiven.wrap(rawDb, {
      getPokeOptions: () => ({ waitUntil: after }),
    });
  }
  return globalForDb.__pglivenDemoPGLiven;
}

export function getDb(): NodePgDatabase {
  if (!globalForDb.__pglivenDemoDb) {
    getPGLiven();
  }
  return globalForDb.__pglivenDemoDb!;
}

/**
 * Demo-only bootstrap: creates the example tables and sample rows once per process.
 * In a real production app, manage schema via Drizzle Kit migrations instead of request-path DDL.
 */
export function ensureDemoSchema(): Promise<void> {
  if (!globalForDb.__pglivenDemoSeeded) {
    const pool = getPool();
    globalForDb.__pglivenDemoSeeded = (async () => {
      await pool.query(`
        CREATE TABLE IF NOT EXISTS demo_orgs (
          id TEXT PRIMARY KEY,
          name TEXT NOT NULL,
          dark_mode BOOLEAN NOT NULL DEFAULT FALSE,
          email_alerts BOOLEAN NOT NULL DEFAULT TRUE,
          auto_assign BOOLEAN NOT NULL DEFAULT FALSE
        );
        CREATE TABLE IF NOT EXISTS demo_tasks (
          id SERIAL PRIMARY KEY,
          org_id TEXT NOT NULL REFERENCES demo_orgs(id) ON DELETE CASCADE,
          title TEXT NOT NULL,
          done BOOLEAN NOT NULL DEFAULT FALSE,
          created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        INSERT INTO demo_orgs (id, name, dark_mode, email_alerts, auto_assign)
        VALUES
          ('acme', 'Acme Corp', true, true, false),
          ('beta', 'Beta Labs', false, true, true),
          ('gamma', 'Gamma Studio', true, false, false)
        ON CONFLICT (id) DO NOTHING;
      `);

      const { rows } = await pool.query("SELECT count(*)::int AS cnt FROM demo_tasks");
      if ((rows[0]?.cnt ?? 0) === 0) {
        await pool.query(`
          INSERT INTO demo_tasks (org_id, title, done) VALUES
            ('acme', 'Open a second tab side-by-side to test live sync', false),
            ('acme', 'Toggle Dark Mode or Email Alerts — updates in ~5ms', true),
            ('acme', 'Move this task to Beta Labs to test cross-org routing', false),
            ('beta', 'Verify Acme edits never wake Beta subscribers', false),
            ('beta', 'Test Kick Member to watch live /revoke eviction', false),
            ('gamma', 'Run UPDATE demo_tasks in psql — polling floor catches it', false);
        `);
      }
    })().catch((err) => {
      globalForDb.__pglivenDemoSeeded = undefined;
      throw err;
    });
  }
  return globalForDb.__pglivenDemoSeeded;
}
