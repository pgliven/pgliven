# pgliven

CLI launcher for [PGLiven](https://github.com/pgliven/pgliven) — run the stateless Rust live SQL server locally without Docker.

## Quick Start

```bash
# Generate a shared 32-byte PGLIVEN_SECRET
npx pgliven keygen

# Start local dev server (loads .env / .env.local, binds 127.0.0.1:4400)
npx pgliven dev

# Inspect whether a query uses KEYED or WILDCARD invalidation
npx pgliven explain --sql "SELECT id, title FROM tasks WHERE org_id = \$1"
```

Downloads the prebuilt platform binary with SHA-256 verification (Linux x64/arm64, macOS x64/arm64, Windows x64).

For production deployments, use the official multi-arch Docker image `ghcr.io/pgliven/pgliven:latest`. See the [full documentation](https://github.com/pgliven/pgliven#readme).
