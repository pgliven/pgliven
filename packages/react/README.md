# @pgliven/react

React hooks and TanStack Query bridge for [PGLiven](https://github.com/pgliven/pgliven) — live Postgres SQL queries with zero WAL replication slots.

## Install

```bash
pnpm add @pgliven/react
```

## Usage

```tsx
"use client";
import { useLiveQuery } from "@pgliven/react";

// 1. Direct Server Component envelope (zero /api/* routes, auto-connects via envelope.url)
const { data } = useLiveQuery(initialEnvelope);

// 2. Server Action / tRPC / TanStack Start loader (zero /api/* routes)
const { data } = useLiveQuery(() => getTasks(orgId), { deps: [orgId] });

// 3. REST API route
const { data } = useLiveQuery(`/api/org/${orgId}/tasks`, { initial });
```

Also exports `<PGLivenProvider>` and `useLiveTanStackQuery()` for `@tanstack/react-query`.

See the [full documentation](https://github.com/pgliven/pgliven#readme).
