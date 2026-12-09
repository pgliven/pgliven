# Getting Started & SDK Guide

PGLiven slots into your existing Postgres backend and React frontend with minimal code changes.

## Install

```bash
# With Drizzle ORM (node-postgres or postgres.js)
pnpm add @pgliven/drizzle @pgliven/react

# Or with raw node-postgres (`pg`)
pnpm add @pgliven/pg @pgliven/react
```

## 1. Setup your DB client once

### Drizzle + `node-postgres` (`pg`)

```ts
// src/lib/db.ts
import { createPGLiven } from "@pgliven/drizzle";
import { drizzle } from "drizzle-orm/node-postgres";
import { Pool } from "pg";
import * as schema from "./schema";

const pool = new Pool({ connectionString: process.env.DATABASE_URL });
const rawDb = drizzle(pool, { schema });

export const pgliven = createPGLiven(rawDb);
export const db = pgliven.wrap(rawDb);
```

> **Build & CLI safe:** `createPGLiven()` resolves `PGLIVEN_SECRET` and `PGLIVEN_URL` lazily on first actual query/ticket call, so top-level `export const pgliven = createPGLiven(rawDb)` never crashes `next build`, `drizzle-kit`, or `/health` routes when runtime secrets aren't loaded yet.

### Drizzle + `postgres.js`

```ts
// src/lib/db.ts
import { createPGLiven } from "@pgliven/drizzle";
import { drizzle } from "drizzle-orm/postgres-js";
import postgres from "postgres";
import * as schema from "./schema";

const client = postgres(process.env.DATABASE_URL!);
const rawDb = drizzle(client, { schema });

export const pgliven = createPGLiven(rawDb);
export const db = pgliven.wrap(rawDb);
```

> **Build & CLI safe:** `createPGLiven()` resolves `PGLIVEN_SECRET` and `PGLIVEN_URL` lazily on first actual query/ticket call, so top-level `export const pgliven = createPGLiven(rawDb)` never crashes `next build`, `drizzle-kit`, or `/health` routes when runtime secrets aren't loaded yet.

> **Serverless tip (Next.js / Vercel / Cloudflare):** Pass `getPokeOptions` so post-commit nudges aren't cut off when a serverless response ends:
> ```ts
> import { after } from "next/server";
> export const db = pgliven.wrap(rawDb, {
>   getPokeOptions: () => ({ waitUntil: after }),
> });
> ```

### Raw `node-postgres` (`pg`)

```ts
import { createPGLiven } from "@pgliven/pg";
import { Pool } from "pg";

const rawPool = new Pool({ connectionString: process.env.DATABASE_URL });
export const pgliven = createPGLiven(rawPool);
export const pool = pgliven.wrap(rawPool);
```

---

## 2. Querying on the server

### Drizzle `db.select()` and `db.query.*`

Both the SQL builder and the relational API work out of the box (primary keys, `Date`, `BigInt`, `jsonb`, arrays, and nested relations are mapped automatically):

```ts
// SQL builder
const tasksEnv = await pgliven.query(
  db.select().from(tasks).where(eq(tasks.orgId, orgId)).orderBy(asc(tasks.id)),
);

// Relational API (findMany / findFirst with nested `with`)
const orgsEnv = await pgliven.query(
  db.query.orgs.findMany({
    where: eq(orgs.id, orgId),
    with: { tasks: true },
  }),
);
```

### Raw `pg`

```ts
const tasksEnv = await pgliven.query<Task>(
  "SELECT id, title, done FROM tasks WHERE org_id = $1 ORDER BY id",
  [orgId],
  { pk: ["id"] },
);
```

> **Returning from HTTP routes:**
> - **Standard Fetch / Next.js routes:** `return pgliven.json(env)` — strips redundant hydrated `data` (compact & `BigInt`-safe) and sets `Cache-Control: no-store`.
> - **Typed RPC frameworks (Hono RPC `hc<AppType>`):** `c.header("Cache-Control", "no-store"); return c.json(pgliven.wire(env))` — sends the exact same compact wire envelope while preserving end-to-end TypeScript inference!

---

## 3. Subscribing in React

You do **not** need `<PGLivenProvider>` or `NEXT_PUBLIC_PGLIVEN_URL` — `pgliven.query()` embeds the public PGLiven URL in the returned envelope so `useLiveQuery` connects automatically.

### Pattern A: Next.js Server Component (zero API routes)

```tsx
// app/tasks/page.tsx
import { db, pgliven } from "@/lib/db";
import { tasks } from "@/lib/schema";
import { TaskList } from "./TaskList";

export default async function Page() {
  const initial = await pgliven.query(db.select().from(tasks));
  return <TaskList initial={initial} />;
}
```

```tsx
// app/tasks/TaskList.tsx
"use client";
import { useRouter } from "next/navigation";
import { useLiveQuery, type LiveQueryEnvelope } from "@pgliven/react";

export function TaskList({ initial }: { initial: LiveQueryEnvelope<Task> }) {
  const router = useRouter();
  const { data: tasks, status } = useLiveQuery(initial, {
    refresh: () => router.refresh(), // refreshes signed token if tab stays open >15m
  });
  return <div>{tasks.length} tasks ({status})</div>;
}
```

### Pattern B: Server Actions, tRPC, oRPC, or TanStack Start (zero API routes)

```tsx
"use client";
import { useLiveQuery } from "@pgliven/react";
import { getTasks } from "./actions"; // Next.js Server Action returning `pgliven.query(...)`

export function TaskList({ orgId }: { orgId: string }) {
  const { data: tasks, isLoading } = useLiveQuery(() => getTasks(orgId), {
    deps: [orgId],
  });
  if (isLoading) return <p>Loading…</p>;
  return <ul>{tasks.map((t) => <li key={t.id}>{t.title}</li>)}</ul>;
}
```

### Pattern C: REST API route

```tsx
const { data: tasks } = useLiveQuery(`/api/org/${orgId}/tasks`, { initial });
```

### Pattern D: TanStack Query bridge

Keep using `useQuery` + optimistic mutations while PGLiven streams live diffs straight into `queryClient.setQueryData()`:

```tsx
"use client";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useLiveTanStackQuery } from "@pgliven/react";

const queryClient = useQueryClient();
const { data: env } = useQuery({
  queryKey: ["tasks", orgId],
  queryFn: () => fetch(`/api/org/${orgId}/tasks`).then((r) => r.json()),
});

useLiveTanStackQuery({
  envelope: env,
  queryClient,
  queryKey: ["tasks-rows", orgId],
  isMutating: mutation.isPending, // buffers incoming live updates until optimistic mutation settles
});
```

---

## 4. Vite+ SPAs, Hono, and Expo / React Native

When your frontend runs on a different origin from your API (Vite+ SPA) or inside React Native (Expo), configure your API transport once on `<PGLivenProvider>`:

### Vite+ SPA (cross-origin cookies)

```tsx
import { PGLivenProvider } from "@pgliven/react";

export function App({ children }: { children: React.ReactNode }) {
  return (
    <PGLivenProvider
      baseUrl={import.meta.env.VITE_API_URL}
      credentials="include"
      renewUrl="/api/pgliven/renew"
      onRenewError={(err) => {
        if ("status" in err && err.status === 401) {
          // redirect to login or refresh session
        }
      }}
    >
      {children}
    </PGLivenProvider>
  );
}
```

### Expo / React Native (Bearer tokens + background pause)

```tsx
import { useEffect, useState } from "react";
import { AppState } from "react-native";
import { PGLivenProvider } from "@pgliven/react";

export function Providers({ children }: { children: React.ReactNode }) {
  const [paused, setPaused] = useState(AppState.currentState !== "active");

  useEffect(() => {
    const sub = AppState.addEventListener("change", (s) => setPaused(s !== "active"));
    return () => sub.remove();
  }, []);

  return (
    <PGLivenProvider
      baseUrl={process.env.EXPO_PUBLIC_API_URL!}
      headers={async () => ({ Authorization: `Bearer ${await getAccessToken()}` })}
      renewUrl="/api/pgliven/renew"
      paused={paused}
    >
      {children}
    </PGLivenProvider>
  );
}
```

*(You can also pass a custom `fetch` directly to `<PGLivenProvider fetch={myAuthedFetch}>` — PGLiven never overrides `credentials` unless you explicitly set it.)*

### Hono RPC (`hc<AppType>`)

```ts
// Backend (Hono)
const routes = app
  .get("/api/tasks", async (c) => {
    const env = await pgliven.query(db.select().from(tasks));
    c.header("Cache-Control", "no-store");
    return c.json(pgliven.wire(env));
  })
  .post(
    "/api/pgliven/renew",
    pgliven.renewHandler.hono({
      authorize: ({ ticket, request: c }) => {
        const user = c.get("user");
        if (!user) return { allow: false, status: 401 };
        return ticket.tags.includes(`user:${user.id}`);
      },
    }),
  );

export type AppType = typeof routes;
```

```tsx
// Frontend (typed automatically via Hono RPC)
const { data: tasks } = useLiveQuery(
  async () => {
    const res = await api.tasks.$get();
    return res.json();
  },
  { deps: [] },
);
```

---

## 5. Drop-in `/api/pgliven/renew` Route Helper

For long-lived sessions (>15 min default ticket TTL), mount one `POST /api/pgliven/renew` endpoint using `pgliven.renewHandler` (handles `POST`-only enforcement, 128 KiB body cap, `Cache-Control: no-store`, and `401`/`403` auth errors automatically):

```ts
// Next.js App Router / Vite+ / TanStack Start / Workers / Bun / Deno
export const POST = pgliven.renewHandler({
  authorize: async ({ ticket, request }) => {
    const session = await getSession(request);
    if (!session) return { allow: false, status: 401 };
    return ticket.tags.includes(`user:${session.userId}`);
  },
});

// Hono (native access to `c` + preserves CORS middleware headers)
app.post("/api/pgliven/renew", pgliven.renewHandler.hono({ authorize }));

// Express / Next.js Pages Router / Node http (works with or without express.json())
app.post("/api/pgliven/renew", pgliven.renewHandler.node({ authorize }));

// Fastify
fastify.post("/api/pgliven/renew", pgliven.renewHandler.fastify({ authorize }));

// SvelteKit / Astro / React Router v7 / Remix (access to `event.locals`)
export const POST = pgliven.renewHandler.event({ authorize });

// Any other / future framework
const handler = pgliven.renewHandler.custom(myFrameworkAdapter, { authorize });
```

*(Returning `{ allow: true, rls, tags, ttlSecs }` from `authorize` also lets you dynamically refresh RLS claims or tags on renewal.)*
