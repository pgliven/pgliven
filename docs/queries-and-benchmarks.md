# Query Rules, Limitations & Benchmarks

## Keyed vs Wildcard Invalidation

PGLiven parses every live query using Postgres's real SQL parser (`pg_query`):

- **KEYED (`WHERE org_id = $1` or `WHERE org_id IN ($1, $2)`):** Changes in Org A **never** re-run Org B's queries.
- **WILDCARD (no top-level equality filter, `OR`, or lateral relational subquery):** Any write to a referenced table re-runs the query (still deduplicated across all browsers watching the exact same query).

Inspect any query locally with:

```bash
npx pgliven explain --sql "SELECT id, title FROM tasks WHERE org_id = \$1"
```

---

## Honest Limitations

- **Online-only:** PGLiven is live server sync (like Convex), not an offline-first local browser database. Reconnecting automatically resyncs state.
- **Plain tables only in V1:** Ordinary Postgres tables (`relkind = 'r'`). SQL `VIEW`s and partitioned parent tables (`relkind = 'p'`) are rejected cleanly.
- **No raw `bytea` result columns:** Cast binary columns to `::text` or `encode(col, 'base64')` in `SELECT`.
- **Drizzle custom decoders:** Built-in `Date`, `BigInt`, `Number`, `jsonb`, arrays, `.mapWith(Number | BigInt | String | Boolean)`, and nested `db.query.*` relations all work. Custom JS decoders (`customType()`, arbitrary `.mapWith(fn)`) are rejected because live patches stream from Rust as JSON.
- **Row cap:** Defaults to 5,000 rows per live query (`PGLIVEN_MAX_QUERY_ROWS`). You can override it for a single query with `pgliven.query(..., { maxQueryRows: 20_000 })` (safely clamped to `PGLIVEN_MAX_QUERY_ROWS_HARD_LIMIT`, default `100_000`).
- **External writes (`psql`, cron jobs, migrations):** Sync automatically within the polling floor (`PGLIVEN_POLL_INTERVAL_MS`, default 500 ms), whereas writes through `pgliven.wrap(db)` push in ~5–15 ms.

---

## Benchmarks

### Local Postgres 18 (release binary)

| Benchmark | Result |
| --- | --- |
| Live update latency (single client, p50 / p99) | **4.55 ms** / **8.61 ms** |
| 100 concurrent clients watching same query (1 DB query, full fanout) | **10.45 ms** |
| Idle write overhead (gate closed, 0 active subscribers) | **+1.4%** |
| Transaction IDs burned on empty idle polls | **0 XIDs** |

### Cloud Postgres — Neon `eu-central-1` (`-pooler` / PgBouncer, TLS)

Measured from a home laptop (~17 ms RTT to AWS Frankfurt) through `apps/example-next`:

| Metric | Laptop → Neon Frankfurt (~17 ms RTT) | Same-Region Cloud (~1 ms RTT est.) |
| --- | --- | --- |
| Write to Neon (`POST /api/org/acme/tasks`) | `28 – 49 ms` | `~2 – 4 ms` |
| Live push after commit (`~5` DB RTTs) | **`104 – 120 ms`** | **`~5 – 6 ms`** |
| Total click → second browser tab | **`142 – 154 ms`** | **`~15 – 20 ms`** |

### Reproducing locally

```bash
pnpm db:up      # starts local Postgres 18 on port 54329
pnpm bench      # runs server/tests/bench.rs in --release mode
```
