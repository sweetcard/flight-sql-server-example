# Multi-stage Dockerfile for Rust Flight SQL Server
# Produces a minimal container with just the server binary + data/TLS assets.
# Build context: repo root (not rust-poc/)

# ---- Stage 1: Build ----
FROM rust:1.88-bookworm AS builder

WORKDIR /app

# Cache dependency compilation: copy Cargo.toml + Cargo.lock first (P1-14)
COPY rust-poc/Cargo.toml rust-poc/Cargo.lock ./
RUN mkdir -p src && \
    echo 'fn main() {}' > src/main.rs && \
    cargo build --locked --release --bin flight_sql_server 2>/dev/null || true && \
    rm -rf src

# Copy actual source and build with --locked (invalidate dummy-main fingerprint & binary)
COPY rust-poc/migrations/ migrations/
COPY rust-poc/src/ src/
RUN touch src/main.rs && \
    rm -rf target/release/flight_sql_server target/release/deps/flight_sql_* target/release/.fingerprint/flight-sql-poc-* && \
    cargo build --locked --release --bin flight_sql_server

# ---- Stage 2: Runtime ----
FROM debian:bookworm-slim

ARG GIT_REVISION="unknown"
LABEL org.opencontainers.image.revision="${GIT_REVISION}"

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates curl bash unzip \
    && rm -rf /var/lib/apt/lists/*

# Install DuckDB CLI (2.0.1 LTS, exact match with bundled libduckdb-sys 1.20001.0)
ARG DUCKDB_CLI_VERSION="2.0.1"
ARG TARGETPLATFORM
RUN case ${TARGETPLATFORM:-linux/amd64} in \
         "linux/amd64")  DUCKDB_FILE="https://github.com/duckdb/duckdb/releases/download/v${DUCKDB_CLI_VERSION}/duckdb-cli-linux-amd64.tar.gz"  ;; \
         "linux/arm64")  DUCKDB_FILE="https://github.com/duckdb/duckdb/releases/download/v${DUCKDB_CLI_VERSION}/duckdb-cli-linux-arm64.tar.gz"  ;; \
         *)  echo "Unsupported TARGETPLATFORM: '${TARGETPLATFORM}'"; exit 1 ;; \
    esac && \
    curl --fail --output /tmp/duckdb.tar.gz --location ${DUCKDB_FILE} && \
    tar -xzf /tmp/duckdb.tar.gz -C /usr/local/bin && \
    rm /tmp/duckdb.tar.gz

# Create non-root user with home directory
RUN groupadd -r flight && useradd -r -g flight -m -d /home/flight flight

COPY --from=builder /app/target/release/flight_sql_server /usr/local/bin/

# Copy backup script and entrypoint
RUN mkdir -p /opt/flight_sql/scripts /opt/flight_sql/extensions
COPY scripts/backup_database.sh /opt/flight_sql/scripts/
COPY rust-poc/docker-entrypoint.sh /opt/flight_sql/
RUN chmod +x /opt/flight_sql/docker-entrypoint.sh /opt/flight_sql/scripts/backup_database.sh

# Pre-install DuckDB 2.0.1 extensions to a fixed shared read-only directory (user-agnostic)
RUN duckdb -c "SET extension_directory='/opt/flight_sql/extensions'; INSTALL httpfs; INSTALL aws; INSTALL avro; INSTALL iceberg; INSTALL icu; INSTALL json; INSTALL fts; INSTALL inet; INSTALL excel;" && \
    chmod -R a+rX /opt/flight_sql/extensions

# Default data, spill, and TLS directories (writable by flight user)
RUN mkdir -p /data /tls /tmp/duckdb_spill && chown -R flight:flight /data /tls /tmp/duckdb_spill

EXPOSE 31337 8080

# Health check using the HTTP health endpoint
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD curl -sf http://localhost:${HEALTH_PORT:-8080}/ready || exit 1

ENV DUCKDB_EXTENSION_DIR="/opt/flight_sql/extensions"
ENV DUCKDB_TIMEZONE="Asia/Shanghai"
ENV DUCKDB_TEMP_DIRECTORY="/tmp/duckdb_spill"
ENV JWT_TTL_SECS="86400"
ENV MALLOC_ARENA_MAX="4"
USER flight

# Offline self-test at image build time: verifies real binary exits 0 AND emits exact pass marker (P1-14)
RUN bash -o pipefail -c '/usr/local/bin/flight_sql_server --self-test --duckdb-sandbox=true 2>&1 | grep -q "Engine self-test PASSED"'

ENTRYPOINT ["/opt/flight_sql/docker-entrypoint.sh"]
CMD []
