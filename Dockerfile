# syntax=docker/dockerfile:1

# --- Stage 1: Build release binary ---
FROM rust:1-slim-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    clang \
    libclang-dev \
    pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Cache Cargo dependency compilation separately from application source
COPY server/Cargo.toml server/Cargo.lock ./
RUN mkdir -p src && \
    printf 'pub fn _dummy() {}\n' > src/lib.rs && \
    printf 'fn main() {}\n' > src/main.rs && \
    cargo build --release --locked --bin pgliven && \
    rm -rf src

# Build the real binary
COPY server/src ./src
COPY server/LICENSE ./LICENSE
RUN touch src/lib.rs src/main.rs && \
    cargo build --release --locked --bin pgliven && \
    strip /app/target/release/pgliven

# --- Stage 2: Minimal non-root runtime image ---
FROM debian:bookworm-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin pgliven

COPY --from=builder /app/target/release/pgliven /usr/local/bin/pgliven
COPY --from=builder /app/LICENSE /usr/share/licenses/pgliven/LICENSE

LABEL org.opencontainers.image.title="PGLiven" \
      org.opencontainers.image.description="Fair-source live SQL query server for pure Postgres" \
      org.opencontainers.image.source="https://github.com/pgliven/pgliven" \
      org.opencontainers.image.licenses="FSL-1.1-ALv2"

USER pgliven

ENV PGLIVEN_BIND=0.0.0.0 \
    PGLIVEN_PORT=4400

EXPOSE 4400

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
    CMD curl -fsS "http://127.0.0.1:${PGLIVEN_PORT}/health" >/dev/null || exit 1

ENTRYPOINT ["pgliven"]
CMD ["serve"]
