# Multi-stage Dockerfile for Rust Flight SQL Server
# Produces a minimal container with just the server binary + data/TLS assets.

# ---- Stage 1: Build ----
FROM rust:bookworm AS builder

WORKDIR /app

# Cache dependency compilation: copy only Cargo files first
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src/catalog && \
    echo 'fn main() {}' > src/main.rs && \
    echo 'pub struct Stub;' > src/backend.rs && \
    echo 'pub struct Stub;' > src/auth.rs && \
    echo 'pub struct Stub;' > src/config.rs && \
    echo '' > src/catalog/mod.rs && \
    cargo build --release --bin flight_sql_server 2>/dev/null || true && \
    rm -rf src

# Copy actual source and build (remove stale binary from dep cache)
COPY src/ src/
RUN rm -f target/release/flight_sql_server target/release/deps/flight_sql_* && \
    cargo build --release --bin flight_sql_server

# ---- Stage 2: Runtime ----
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Create non-root user with home directory
RUN groupadd -r flight && useradd -r -g flight -m -d /home/flight flight

COPY --from=builder /app/target/release/flight_sql_server /usr/local/bin/

# Default data and TLS directories (writable by flight user)
RUN mkdir -p /data /tls && chown -R flight:flight /data /tls

EXPOSE 31337 8080

# Health check using the HTTP health endpoint
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD curl -sf http://localhost:8080/healthz || exit 1

USER flight

ENTRYPOINT ["flight_sql_server"]
CMD ["-D", ""]
