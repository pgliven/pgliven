# Deployment & Environment Reference

PGLiven is a single stateless Rust binary — no volumes, no Redis, and no Postgres logical replication slots.

---

## Deploying on Dokploy

### 1. Deploy the PGLiven service
1. Create a new **Application → Docker** (or add a service in Docker Compose):
   - **Image:** `ghcr.io/pgliven/pgliven:latest` (multi-arch `linux/amd64` + `linux/arm64`)
2. Add **2 environment variables**:
   ```env
   DATABASE_URL=postgres://...
   PGLIVEN_SECRET=<output of `npx pgliven keygen`>
   ```
   *(Tip: define `PGLIVEN_SECRET` once as a Dokploy project-level shared variable and reference it in both services.)*
3. Add a **Domain** (e.g. `live.yourdomain.com`) pointing to container port **`4400`** with **HTTPS** enabled. Traefik upgrades WebSockets (`wss://`) automatically.

### 2. Configure your app service
Add **2 environment variables**:
```env
PGLIVEN_SECRET=<same secret>
PGLIVEN_URL=https://live.yourdomain.com
```

*(Optional internal-network optimization: if your app and PGLiven share a Docker network, set `PGLIVEN_ADMIN_PORT=4401` and `PGLIVEN_ADMIN_BIND=0.0.0.0` on PGLiven without exposing `4401` to a domain, then on your app set `PGLIVEN_URL=http://<pgliven-service>:4401` and `PGLIVEN_PUBLIC_URL=https://live.yourdomain.com`.)*

---

## Postgres Host Notes

- **Neon:** Works with both Direct and `-pooler` (PgBouncer) URLs. Keep `?sslmode=require`; drop `&channel_binding=require` if `sqlx` complains. Neon scales to zero automatically when no browser tabs are connected.
- **Supabase:** Works on both Direct (5432) and Supavisor Transaction Pooler (6543). Supports optional Postgres RLS claims (`request.jwt.claim.*`).
- **RDS / Aurora / Railway / Render / Self-hosted:** Works on any Postgres 14–18 without superuser or `wal_level = logical`.

---

## Environment Variables

### Server (`pgliven serve` / Docker)

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `DATABASE_URL` | **Yes** | — | Postgres connection string. |
| `PGLIVEN_SECRET` | **Yes*** | — | Shared 32+ byte master secret (16+ in `dev`). Derives separate ticket & admin keys via HKDF-SHA256. |
| `PGLIVEN_PORT` | No | `4400` | Public HTTP / WebSocket port. |
| `PGLIVEN_BIND` | No | `0.0.0.0` (`127.0.0.1` in dev) | Bind IP for public listener. |
| `PGLIVEN_INSTALL_MODE` | No | `auto` | `auto` (install triggers on first subscribe with 200ms `lock_timeout` + boot re-check), `boot` (only `PGLIVEN_TABLES`), or `off` (DBA-managed via `pgliven sql`). |
| `PGLIVEN_SCHEMAS` | No | `public` | Comma-separated schemas allowed for `auto` trigger installation (`*` for all non-system schemas). |
| `PGLIVEN_TABLES` | No | — | Explicit comma-separated tables (e.g. `orgs,tasks`). Required only in `boot` mode. |
| `PGLIVEN_ADMIN_PORT` | No | *(shared)* | Optional separate internal port for `/poke` and `/revoke`. |
| `PGLIVEN_ADMIN_BIND` | No | `127.0.0.1` | Bind IP when `PGLIVEN_ADMIN_PORT` is set. |
| `PGLIVEN_TICKET_KEYS` | No* | *(derived)* | Optional rotatable keys (`k2:<32+>,k1:<old>`) overriding `PGLIVEN_SECRET`. |
| `PGLIVEN_ADMIN_SECRET` | No* | *(derived)* | Optional separate 32+ byte admin secret overriding `PGLIVEN_SECRET`. |
| `PGLIVEN_ADMIN_DATABASE_URL` | No | `DATABASE_URL` | Optional elevated DB URL used only for trigger DDL while runtime queries use a read-only role. |
| `PGLIVEN_ALLOWED_RLS_ROLES` | No | *(empty)* | Allowlisted Postgres roles for `rls.role` switching. |
| `PGLIVEN_ALLOWED_RLS_PREFIXES` | No | `request.,app.` | Allowed GUC prefixes for `rls.claims`. |
| `PGLIVEN_POLL_INTERVAL_MS` | No | `500` | Background polling floor while ≥1 subscriber is active (catches external `psql` writes). |
| `PGLIVEN_MAX_QUERY_ROWS` | No | `5000` | Default maximum rows per live query (overridable per query via `pgliven.query(..., { maxQueryRows })`). |
| `PGLIVEN_MAX_QUERY_ROWS_HARD_LIMIT` | No | `100000` | Hard safety ceiling on per-query `maxQueryRows` overrides so one query can never OOM the server. |
| `PGLIVEN_STATEMENT_TIMEOUT_MS` | No | `5000` | Read-only SQL statement timeout. |

### App SDK (`@pgliven/drizzle`, `@pgliven/pg`, `@pgliven/core`)

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `PGLIVEN_SECRET` | **Yes*** | — | Same master secret as the PGLiven server. |
| `PGLIVEN_URL` | No | `http://127.0.0.1:4400` | URL of PGLiven used by `/poke`, `/revoke`, and embedded in envelopes for browsers. |
| `PGLIVEN_PUBLIC_URL` | No | `PGLIVEN_URL` | Optional browser-facing URL when `PGLIVEN_URL` points to an internal Docker address (e.g. `http://pgliven:4401`). |
| `PGLIVEN_TICKET_KEYS` | No* | *(derived)* | Optional override matching server's `PGLIVEN_TICKET_KEYS`. |
| `PGLIVEN_ADMIN_SECRET` | No* | *(derived)* | Optional override matching server's `PGLIVEN_ADMIN_SECRET`. |
