# PGLiven

**Convex-style live SQL queries for any existing Postgres database.**

Zero WAL logical replication slots. Zero Postgres extensions. Zero vendor lock-in. Works on Neon, Supabase, AWS RDS, Railway, Render, self-hosted Postgres, and behind PgBouncer transaction pooling — using your existing ORM (**Drizzle** or raw **`pg`**) and your existing backend auth.

---

## Why PGLiven?

Most Postgres realtime/sync engines require logical replication (`wal_level = logical`), persistent disk volumes, or custom query languages. **PGLiven** runs as a single stateless Rust binary alongside your existing Postgres database:

- **Works on any Postgres (14–18):** Uses lightweight statement-level triggers + an `UNLOGGED` inbox table inside a private `pgliven` schema. Safe behind PgBouncer / Neon `-pooler` / Supabase Supavisor transaction pooling.
- **Zero idle overhead:** A non-transactional Postgres sequence gate shuts automatically when no browsers are watching (~1.4% idle write overhead, **0 transaction IDs** burned when idle, lets serverless Postgres like Neon scale to zero).
- **Your backend stays in charge of auth:** Your API route or Server Component runs the initial `SELECT` and mints an AES-256-GCM encrypted **Watch Ticket** containing the SQL, bound params, optional Postgres RLS claims, and revocation tags. Browsers never see or tamper with SQL.
- **Tenant-isolated & deduplicated:** Parses queries with Postgres's own parser (`pg_query`), indexes `WHERE` equality keys (e.g., `org_id = $1`) so edits in Org A never re-run Org B's queries, deduplicates identical queries across thousands of browsers, and streams minimal row diffs (`upsert` / `delete`) over 1 shared WebSocket per tab.
- **Instant revocation:** `pgliven.revoke(["org:acme:member:alice"])` evicts Alice's live subscriptions across all tabs in ~5 ms — persisted in Postgres so restarts can't undo it.

---

## Quick Start (Drizzle + Next.js App Router)

### 1. Start PGLiven locally

Generate a dev secret and add it to `.env.local` alongside your `DATABASE_URL`:

```bash
npx pgliven keygen
```

```env
# .env.local
DATABASE_URL=postgres://postgres:pgliven@localhost:54329/pgliven
PGLIVEN_SECRET=<paste output from pgliven keygen>
PGLIVEN_URL=http://127.0.0.1:4400
NEXT_PUBLIC_PGLIVEN_URL=http://127.0.0.1:4400
```

Start the dev server (automatically loads `.env` / `.env.local`, binds `127.0.0.1:4400`, and lazily installs triggers on any table you query):

```bash
npx pgliven dev
```

### 2. Wire your database (`src/lib/db.ts`)

```ts
import { createPGLiven } from "@pgliven/drizzle";
import { drizzle } from "drizzle-orm/node-postgres";
import { after } from "next/server";
import { Pool } from "pg";

const pool = new Pool({ connectionString: process.env.DATABASE_URL });
const rawDb = drizzle(pool);

export const pgliven = createPGLiven(rawDb);

// Automatically pokes PGLiven strictly after writes & committed transactions
export const db = pgliven.wrap(rawDb, {
  getPokeOptions: () => ({ waitUntil: after }),
});
```

### 3. Run a live query on the server & subscribe in React

```ts
// app/api/org/[orgId]/tasks/route.ts
import { asc, eq } from "drizzle-orm";
import { db, pgliven } from "@/lib/db";
import { tasks } from "@/lib/schema";

export async function GET(_req: Request, { params }: { params: Promise<{ orgId: string }> }) {
  const { orgId } = await params; // verify session & org access first
  const env = await pgliven.query(
    db.select().from(tasks).where(eq(tasks.orgId, orgId)).orderBy(asc(tasks.id)),
    { tags: [`org:${orgId}`, `org:${orgId}:member:${user.id}`] },
  );
  return pgliven.json(env); // compact, BigInt-safe JSON with Cache-Control: no-store
}
```

```tsx
// app/layout.tsx
import { PGLivenProvider } from "@pgliven/react";

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html>
      <body>
        <PGLivenProvider
          url={process.env.NEXT_PUBLIC_PGLIVEN_URL!}
          renewUrl="/api/pgliven/renew"
        >
          {children}
        </PGLivenProvider>
      </body>
    </html>
  );
}
```

```tsx
// components/TaskList.tsx
"use client";
import { useLiveQuery, type LiveQueryEnvelope } from "@pgliven/react";

export function TaskList({ orgId, initial }: { orgId: string; initial: LiveQueryEnvelope<Task> }) {
  const { data: tasks, status } = useLiveQuery<Task>(`/api/org/${orgId}/tasks`, { initial });
  return (
    <ul>
      {tasks.map((t) => (
        <li key={t.id}>{t.title}</li>
      ))}
    </ul>
  );
}
```

Need **TanStack Query** instead of `useLiveQuery`? Use `useLiveTanStackQuery({ envelope, queryClient, queryKey, isMutating })` — it streams live server patches straight into `queryClient.setQueryData()` while buffering updates during in-flight optimistic mutations.

Using **raw `node-postgres` (`pg`)** instead of Drizzle? Swap `@pgliven/drizzle` for `@pgliven/pg`:

```ts
import { createPGLiven } from "@pgliven/pg";
const pgliven = createPGLiven(pool);
const wrappedPool = pgliven.wrap(pool);
const env = await pgliven.query<Task>("SELECT id, title FROM tasks WHERE org_id = $1", [orgId], { pk: ["id"] });
```

---

## How It Works

1. **Initial render + Watch Ticket:** Your server executes the read-only SQL, hashes the canonical rows (SHA-256), and encrypts `{ sql, params, pk, hash, rls, tags, iat, exp }` with HKDF-SHA256 + AES-256-GCM.
2. **Zero-redundancy WebSocket subscribe:** The browser opens 1 shared WebSocket to PGLiven. If the SSR hash still matches Postgres, PGLiven replies `"subscribed"` without resending rows.
3. **Gated triggers + `/poke` + polling floor:** Statement-level triggers record `(relid, changed_keys)` into `pgliven.changes` (`UNLOGGED`) only while the sequence gate is open. `pgliven.wrap(db)` sends a post-commit `POST /poke` for ~5 ms wakeups, while a background polling floor catches direct `psql` or background-worker writes automatically.
4. **Keyed invalidation + minimal diffs:** PGLiven drains changes in a single atomic fenced CTE, re-runs only the affected unique queries inside `BEGIN TRANSACTION READ ONLY ... ROLLBACK` (with a strict SQL function allowlist), computes minimal ordered/unordered row diffs, and fans them out to every matching subscriber.

---

## Production Deployment (Docker / Dokploy)

Generate **one** shared secret (ticket encryption and `/poke` / `/revoke` keys are derived separately via HKDF-SHA256):

```bash
npx pgliven keygen
# PGLIVEN_SECRET=<32-byte-secret>
```

Run the stateless container (no disk volumes required; triggers install automatically on first subscribe and re-sync on boot):

```bash
docker run -p 4400:4400 \
  -e DATABASE_URL="postgres://..." \
  -e PGLIVEN_SECRET="..." \
  ghcr.io/pgliven/pgliven:latest
```

In your app, set the same `PGLIVEN_SECRET` plus `PGLIVEN_URL=https://live.yourdomain.com` (the SDK embeds the public URL in each `LiveQueryEnvelope`, so `<PGLivenProvider>` doesn't even need a build-time `NEXT_PUBLIC_PGLIVEN_URL` env var!).

Optional production hardening overrides:
- Set `PGLIVEN_ADMIN_PORT=4401` (binds `127.0.0.1` by default, or `0.0.0.0` on a private Docker network) + `PGLIVEN_PUBLIC_URL=https://live.yourdomain.com` on your app to keep `/poke` and `/revoke` off the public WebSocket port.
- Need zero-downtime key rotation? Pass `PGLIVEN_TICKET_KEYS=k2:...,k1:...` and `PGLIVEN_ADMIN_SECRET=...` (via `npx pgliven keygen --split`).
- Prefer strict boot-only or DBA-managed migrations over `auto` triggers? Set `PGLIVEN_INSTALL_MODE=boot` + `PGLIVEN_TABLES=orgs,tasks`, or run `PGLIVEN_TABLES="orgs,tasks" pgliven sql > pgliven_install.sql` and boot with `PGLIVEN_INSTALL_MODE=off` + `PGLIVEN_RUNTIME_ROLE`.

---

## Benchmarks

### Local Postgres 18 (release binary, `server/tests/bench.rs`)

| Benchmark | Result |
| --- | --- |
| Live update latency (single client, p50 / p99) | **4.55 ms** / **8.61 ms** |
| 100 concurrent clients watching same query (1 DB query, full fanout) | **10.45 ms** |
| Idle write overhead (gate closed, 0 active subscribers) | **+1.4%** |
| Transaction IDs burned on empty idle polls | **0 XIDs** |

### Cloud Postgres — Neon `eu-central-1` (`-pooler` / PgBouncer, TLS)

Measured from a home laptop (~17 ms RTT to AWS Frankfurt) through the Next.js App Router demo (`apps/example-next`):

| Metric | Laptop → Neon Frankfurt (~17 ms RTT) | Same-Region Cloud (~1 ms RTT est.) |
| --- | --- | --- |
| Write to Neon (`POST /api/org/acme/tasks`) | `28 – 49 ms` | `~2 – 4 ms` |
| Live push after commit (`~5` DB RTTs) | **`104 – 120 ms`** | **`~5 – 6 ms`** |
| Total click → second browser tab | **`142 – 154 ms`** | **`~15 – 20 ms`** |

---

## Honest Host & ORM Compatibility Matrix

### Postgres Hosts

| Host / Setup | Status | Notes |
| --- | --- | --- |
| **Neon** (Direct & `-pooler`) | Supported | Works over TLS + PgBouncer transaction pooling. Scales to zero when idle (stays awake while ≥1 browser tab is actively connected; Visibility pause disconnects background tabs after 60 s). Drop `&channel_binding=require` from URL if using `sqlx` (keep `?sslmode=require`). |
| **Supabase** (Direct & Supavisor 6543) | Supported | Works over TLS + transaction pooling; supports optional `rls: { role, claims }` (`request.jwt.claim.*`). |
| **AWS RDS / Aurora** (Direct & RDS Proxy) | Supported | No logical replication slot or superuser required. |
| **Railway / Render / Fly Postgres** | Supported | Works even on managed plans without logical replication. |
| **Self-hosted Postgres 14–18 + PgBouncer** | Supported | Tested across Postgres 14–18; uses unnamed/Simple Query protocol with `statement_cache_capacity(0)`. |
| **Partitioned tables (`relkind = 'p'`)** | Not in V1 | Rejected cleanly at subscribe time; V1 supports plain ordinary tables (`relkind = 'r'`). |

### ORMs, Drivers & Frameworks

| Tool | Status | Notes |
| --- | --- | --- |
| **Drizzle ORM** (`@pgliven/drizzle`) | Supported | `db.select().from(...)` with joins, `GROUP BY`, `ORDER BY`, `bigint`, `timestamp`, `jsonb`, arrays, and `.mapWith(Number\|BigInt)`. **`db.query.*` relational queries and `customType()` are not supported in V1** (rejected with a clear error). |
| **`node-postgres` (`pg`)** (`@pgliven/pg`) | Supported | Any read-only parameterized `SELECT` query + transaction-aware `pgliven.wrap(pool)`. |
| **React 18 / 19 & Next.js App Router** (`@pgliven/react`) | Supported | Plain-object SSR/RSC Flight envelopes, `<PGLivenProvider>`, `useLiveQuery()`, and `useLiveTanStackQuery()`. |
| **Vanilla Browser / Node** (`@pgliven/client`) | Supported | Zero-dependency multiplexed WebSocket client. |
| **Kysely / Prisma** | Post-V1 | Planned adapters (`@pgliven/kysely`, `@pgliven/prisma`) plugging into `@pgliven/core`. |

---

## CLI Reference

| Command | Description |
| --- | --- |
| `pgliven dev [--port 4400] [--host 127.0.0.1]` | Local dev mode (loads `.env*`, binds `127.0.0.1`, `auto` triggers). |
| `pgliven serve [--port 4400] [--host 0.0.0.0]` | Production server (32+ byte `PGLIVEN_SECRET`, safe `auto` triggers by default, optional `boot`/`off`). |
| `pgliven keygen [--split]` | Generates a 32-byte `PGLIVEN_SECRET` (or separate `PGLIVEN_TICKET_KEYS` + `PGLIVEN_ADMIN_SECRET` with `--split` / `--prod`). |
| `pgliven sql [--env-file ...]` | Prints idempotent SQL to install schema, triggers, and optional role grants. |
| `pgliven explain --sql "<SELECT ...>"` | Shows whether each referenced table uses `KEYED` or `WILDCARD` invalidation. |
| `pgliven explain <ticket> [--allow-expired]` | Decrypts and inspects an encrypted Watch Ticket. |
| `pgliven uninstall [--dry-run] [--yes]` | Removes all PGLiven triggers and drops the `pgliven` schema cleanly. |

---

## Try the Included Next.js Demo

```bash
pnpm install
pnpm db:up                                                   # starts local Postgres 18
cp apps/example-next/.env.example apps/example-next/.env.local
cargo build --manifest-path server/Cargo.toml                # or `npx pgliven dev` once published

# Terminal 1
cd apps/example-next && ../../server/target/debug/pgliven dev

# Terminal 2
pnpm --filter example-next dev
```

Open `http://localhost:3000/?org=acme&member=alice` and `http://localhost:3000/?org=beta&member=bob` side by side.

---

## Licensing

PGLiven uses a split Fair Source + MIT model (see [LICENSE.md](./LICENSE.md)):

- **`server/`** — [**FSL-1.1-ALv2**](./server/LICENSE): Free to read, modify, and self-host — including for your own commercial applications. Cannot be offered as a competing commercial product or managed service. Automatically converts to **Apache-2.0** two years after each release.
- **`packages/*` & `apps/*`** — [**MIT**](./packages/LICENSE): Permissive open source for all SDKs (`@pgliven/*`), CLI launcher (`pgliven`), and example apps.
