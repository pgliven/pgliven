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

> **Returning from HTTP routes:** Use `return pgliven.json(env)` — it strips redundant hydrated `data` (keeping the response compact and `BigInt`-safe) and sets `Cache-Control: no-store`.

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
