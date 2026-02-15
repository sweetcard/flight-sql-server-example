# Multi-stage Dockerfile for Rust Flight SQL Server
# Produces a minimal container with just the server binary + data/TLS assets.

# ---- Stage 1: Build ----
FROM rust:1.84 AS builder

WORKDIR /app

# Cache dependency compilation: copy only Cargo files first
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src && echo 'fn main() {}' > src/main.rs && \
    echo 'pub struct Stub;' > src/backend.rs && \
    echo 'pub struct Stub;' > src/auth.rs && \
    echo 'pub struct Stub;' > src/config.rs && \
    cargo build --release --bin flight_sql_server 2>/dev/null || true && \
    rm -rf src

# Copy actual source and build
COPY src/ src/
RUN cargo build --release --bin flight_sql_server

# ---- Stage 2: Runtime ----
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/target/release/flight_sql_server /usr/local/bin/

# Default data and TLS directories
RUN mkdir -p /data /tls

EXPOSE 31337

ENTRYPOINT ["flight_sql_server"]
CMD ["-D", "/data/TPC-H-small.duckdb"]
