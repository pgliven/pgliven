# @pgliven/drizzle

Drizzle ORM adapter for [PGLiven](https://github.com/pgliven/pgliven) — Convex-style live SQL queries for any Postgres database with zero WAL replication slots.

Supports both **`drizzle-orm/node-postgres` (`pg`)** and **`drizzle-orm/postgres-js`**, and both **`db.select().from(...)`** and **`db.query.*.findMany()` / `findFirst()`** (with nested `with: { ... }` relations).

## Install

```bash
pnpm add @pgliven/drizzle @pgliven/react
```

## Usage

```ts
import { createPGLiven } from "@pgliven/drizzle";
import { drizzle } from "drizzle-orm/node-postgres"; // or "drizzle-orm/postgres-js"
import { Pool } from "pg";
import * as schema from "./schema";

const pool = new Pool({ connectionString: process.env.DATABASE_URL });
const rawDb = drizzle(pool, { schema });

export const pgliven = createPGLiven(rawDb);
export const db = pgliven.wrap(rawDb); // auto-pokes PGLiven after writes & commits
```

```ts
// Run any Drizzle query live (db.select() or db.query.*)
const env = await pgliven.query(
  db.query.orgs.findMany({ with: { tasks: true } }),
);
```

See the [full documentation](https://github.com/pgliven/pgliven#readme).
