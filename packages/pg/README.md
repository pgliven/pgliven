# @pgliven/pg

`node-postgres` (`pg`) adapter for [PGLiven](https://github.com/pgliven/pgliven) — live SQL queries for any Postgres database with zero WAL replication slots.

## Install

```bash
pnpm add @pgliven/pg @pgliven/react
```

## Usage

```ts
import { createPGLiven } from "@pgliven/pg";
import { Pool } from "pg";

const rawPool = new Pool({ connectionString: process.env.DATABASE_URL });
export const pgliven = createPGLiven(rawPool);
export const pool = pgliven.wrap(rawPool); // auto-pokes PGLiven after writes & commits

const env = await pgliven.query<Task>(
  "SELECT id, title, done FROM tasks WHERE org_id = $1 ORDER BY id",
  [orgId],
  { pk: ["id"] },
);
```

See the [full documentation](https://github.com/pgliven/pgliven#readme).
