# PGLiven

**Convex-style live SQL queries for any existing Postgres database.**

Zero WAL logical replication slots. Zero Postgres extensions. Zero vendor lock-in. Works on Neon, Supabase, AWS RDS, Railway, Render, Dokploy, and behind PgBouncer — using your existing ORM (**Drizzle** or **`pg`**) and your existing backend auth.

```
  [ Browser ] ──(1) normal request──▶ [ Your App ] ──▶ [ Postgres ]
              ◀─(2) data + token───────┘
  [ Browser ] ──(3) WebSocket────────▶ [ PGLiven ] ◀── watches changes
              ◀─(4) live row diffs─────┘
```

---

## Quick Start (3 tiny changes, zero `/api/*` routes required)

### 1. Start PGLiven next to Postgres

Generate one shared secret and add it to `.env.local`:

```bash
npx pgliven keygen
```

```env
DATABASE_URL=postgres://postgres:pgliven@localhost:54329/pgliven
PGLIVEN_SECRET=<paste output from pgliven keygen>
PGLIVEN_URL=http://127.0.0.1:4400
```

Run PGLiven locally (no Docker required):

```bash
npx pgliven dev
```

### 2. Wrap your database once (`src/lib/db.ts`)

Works with both **`node-postgres` (`pg`)** and **`postgres.js`**:

```ts
import { createPGLiven } from "@pgliven/drizzle";
import { drizzle } from "drizzle-orm/node-postgres"; // or "drizzle-orm/postgres-js"
import { after } from "next/server";
import { Pool } from "pg";
import * as schema from "./schema";

const pool = new Pool({ connectionString: process.env.DATABASE_URL });
const rawDb = drizzle(pool, { schema });

export const pgliven = createPGLiven(rawDb);

// Writes & committed transactions automatically notify PGLiven
export const db = pgliven.wrap(rawDb, {
  getPokeOptions: () => ({ waitUntil: after }),
});
```

### 3. Wrap any Drizzle query & subscribe in React

Works with **`db.select()`** AND **`db.query.*.findMany()` / `findFirst()`**:

```tsx
// app/tasks/page.tsx (Server Component — no /api/* route needed!)
import { eq } from "drizzle-orm";
import { db, pgliven } from "@/lib/db";
import { tasks } from "@/lib/schema";
import { TaskList } from "./TaskList";

export default async function TasksPage() {
  const initial = await pgliven.query(
    db.query.tasks.findMany({
      where: eq(tasks.orgId, orgId),
      with: { assignee: true },
    }),
  );
  return <TaskList initial={initial} />;
}
```

```tsx
// app/tasks/TaskList.tsx
"use client";
import { useLiveQuery } from "@pgliven/react";

export function TaskList({ initial }: { initial: Awaited<ReturnType<typeof getTasks>> }) {
  // Connects automatically using the URL embedded in `initial` — no NEXT_PUBLIC_* env var needed!
  const { data: tasks } = useLiveQuery(initial);

  return (
    <ul>
      {tasks.map((t) => (
        <li key={t.id}>{t.title}</li>
      ))}
    </ul>
  );
}
```

**Using Vite+ / Hono / Expo (React Native) / Express?** PGLiven treats SPAs, mobile, and standalone API servers as first-class:

```tsx
// Vite+ SPA (cross-origin cookies)
<PGLivenProvider
  baseUrl={import.meta.env.VITE_API_URL}
  credentials="include"
  renewUrl="/api/pgliven/renew"
>

// Expo / React Native (Bearer token + AppState background pause)
<PGLivenProvider
  baseUrl={process.env.EXPO_PUBLIC_API_URL!}
  headers={async () => ({ Authorization: `Bearer ${await getToken()}` })}
  renewUrl="/api/pgliven/renew"
  paused={appState !== "active"}
>
```

```ts
// Hono API: drop-in /renew route + typed Hono RPC live query endpoint
app.post(
  "/api/pgliven/renew",
  pgliven.renewHandler.hono({
    authorize: ({ ticket, request: c }) => {
      const user = c.get("user");
      if (!user) return { allow: false, status: 401 };
      return ticket.tags.includes(`user:${user.id}`);
    },
  }),
);

app.get("/api/tasks", async (c) => {
  const env = await pgliven.query(db.select().from(tasks));
  c.header("Cache-Control", "no-store");
  return c.json(pgliven.wire(env)); // preserves Hono RPC (hc<AppType>) types!
});
```

**Prefer Server Actions, tRPC, TanStack Start, or REST endpoints?** `useLiveQuery` supports all of them:

```tsx
// Server Action / tRPC / Hono RPC / TanStack Start loader
const { data } = useLiveQuery(() => getTasks(orgId), { deps: [orgId] });

// REST API route
const { data } = useLiveQuery(`/api/org/${orgId}/tasks`, { initial });
```

Using **TanStack Query**? Use `useLiveTanStackQuery({ envelope, queryClient, queryKey, isMutating })`.
Using **raw `pg`** without Drizzle? Use `@pgliven/pg` (`createPGLiven(pool)`).

---

## Documentation

- **[Getting Started & SDK Guide](docs/getting-started.md)** — Next.js, Hono (incl. Hono RPC), Vite+ SPAs, Expo / React Native, Express/Fastify, Drizzle (`pg` & `postgres.js`), raw `pg`, TanStack Query, and drop-in `renewHandler`.
- **[Deployment & Env Reference](docs/deployment.md)** — Dokploy, Docker, Neon, Supabase, PgBouncer, and all environment variables.
- **[Security, Auth & Permissions](docs/security-and-auth.md)** — How signed query tokens work, SQL/RLS permissions, and optional `revoke()` / `/renew`.
- **[Query Rules & Benchmarks](docs/queries-and-benchmarks.md)** — Keyed vs wildcard invalidation, limitations, and how to reproduce benchmarks.

---

## Production Deployment (Docker / Dokploy)

1. Deploy `ghcr.io/pgliven/pgliven:latest` on port **`4400`** behind HTTPS (e.g. `https://live.yourdomain.com`):
   ```env
   DATABASE_URL=postgres://...
   PGLIVEN_SECRET=<32+ byte secret from `npx pgliven keygen`>
   ```
2. On your app, set the exact same `PGLIVEN_SECRET` plus `PGLIVEN_URL=https://live.yourdomain.com`.

That's it — triggers install automatically on first subscribe (with short lock timeouts + background retry) and re-check on boot. Strict boot-only / DBA migration modes (`PGLIVEN_INSTALL_MODE=boot|off`) and separate admin ports remain optional overrides — see [docs/deployment.md](docs/deployment.md).

---

## Benchmarks

### Local Postgres 18 (release binary, [`server/tests/bench.rs`](server/tests/bench.rs))

| Benchmark | Result |
| --- | --- |
| Live update latency (single client, p50 / p99) | **4.55 ms** / **8.61 ms** |
| 100 concurrent clients watching same query (1 DB query, full fanout) | **10.45 ms** |
| Idle write overhead (gate closed, 0 active subscribers) | **+1.4%** |
| Transaction IDs burned on empty idle polls | **0 XIDs** |

Reproduce locally with `pnpm db:up && pnpm bench`. See [docs/queries-and-benchmarks.md](docs/queries-and-benchmarks.md) for cloud Neon results and methodology.

---

## Compatibility Matrix

| Tool / Host | Status | Notes |
| --- | --- | --- |
| **Postgres 14–18** (Neon, Supabase, RDS, Railway, Fly, Dokploy, PgBouncer) | Supported | Transaction pooling safe (`statement_cache_capacity(0)`). No WAL slots or extensions. Plain tables (`relkind = 'r'`). |
| **Drizzle ORM** (`@pgliven/drizzle`) | Supported | Both `db.select().from(...)` AND `db.query.*.findMany()` / `findFirst()` with nested `with: { ... }` relations, using **`node-postgres` (`pg`)** or **`postgres.js`**. |
| **`node-postgres` (`pg`)** (`@pgliven/pg`) | Supported | Any parameterized `SELECT` + transaction-aware `pgliven.wrap(pool)`. |
| **React 18 / 19, Next.js, Vite+ & Expo / React Native** (`@pgliven/react`) | Supported | `useLiveQuery(initial \| loader \| url)`, optimistic `mutate()`, `useLiveTanStackQuery()`, cross-origin `baseUrl` / `credentials` / async `headers`, and declarative `paused`. |
| **Backend Route Helpers** (`@pgliven/core`, `@pgliven/pg`, `@pgliven/drizzle`) | Supported | Drop-in `pgliven.renewHandler` (Next.js App Router, Hono, Node/Express, Fastify, SvelteKit/Astro/Remix, + `.custom(...)`) and `pgliven.wire(env)` for typed RPCs. |
| **Vanilla Browser / Node / RN** (`@pgliven/client`) | Supported | Zero-dependency multiplexed WebSocket client with automatic multi-tab socket sharing (`BroadcastChannel` + Web Locks). |

---

## CLI Reference

| Command | Description |
| --- | --- |
| `npx pgliven dev` | Local dev server (loads `.env` / `.env.local`, binds `127.0.0.1:4400`, auto triggers). |
| `npx pgliven serve` | Production server (binds `0.0.0.0:4400`, requires 32+ byte `PGLIVEN_SECRET`). |
| `npx pgliven keygen [--split]` | Generates a 32-byte `PGLIVEN_SECRET` (or rotatable `PGLIVEN_TICKET_KEYS` + `PGLIVEN_ADMIN_SECRET` with `--split`). |
| `npx pgliven explain --sql "<SELECT ...>"` | Shows whether each table uses `KEYED` or `WILDCARD` invalidation. |
| `npx pgliven sql` | Prints idempotent SQL for DBA-managed migrations (`PGLIVEN_INSTALL_MODE=off`). |
| `npx pgliven uninstall [--dry-run] [--yes]` | Removes all PGLiven triggers and drops the private `pgliven` schema cleanly. |

---

## Licensing

- **SDKs & CLI (`packages/*`)**: MIT
- **Server (`server/*`)**: Fair Source License (`FSL-1.1-ALv2`, converts to Apache 2.0 after 2 years)
