# Flight SQL Server (Rust)

A Rust implementation of the Apache Arrow Flight SQL server with DuckDB v1.4.4 backend. Drop-in replacement for the C++ version with identical CLI flags, environment variables, and full Python test suite compatibility.

## Quick Start

```bash
# Build
cd rust-poc
cargo build --release --bin flight_sql_server

# Run (requires FLIGHT_PASSWORD)
FLIGHT_PASSWORD=testing123 ./target/release/flight_sql_server \
  -D ../data/TPC-H-small.duckdb \
  -T ../tls/cert0.pem ../tls/cert0.key \
  -Q
```

## CLI Flags

| Flag | Env Var | Default | Description |
|------|---------|---------|-------------|
| `-H` | `FLIGHT_HOSTNAME` | `0.0.0.0` | Listen hostname |
| `-R` | — | `31337` | Listen port |
| `-D` | `DATABASE_FILENAME` | `:memory:` | DuckDB database file |
| `-U` | `FLIGHT_USERNAME` | `flight_username` | Auth username |
| `-P` | `FLIGHT_PASSWORD` | (required) | Auth password |
| `-S` | `SECRET_KEY` | (random UUID) | JWT signing key |
| `-T` | — | (disabled) | TLS cert + key paths |
| `-M` | — | (disabled) | mTLS CA cert path |
| `-I` | `INIT_SQL_COMMANDS` | — | Init SQL (semicolon-separated) |
| `-F` | `INIT_SQL_COMMANDS_FILE` | — | Path to init SQL file |
| `-Q` | — | `false` | Print queries to log |

## Testing

```bash
# Rust unit tests (45 tests)
cargo test

# Python integration tests (248 tests, requires running server)
python -m pytest ../scripts/tests/ --timeout=120 -q \
  --deselect ../scripts/tests/test_concurrent_metadata.py
```

## Docker

```bash
docker build -t flight-sql-rust -f Dockerfile .
docker run -e FLIGHT_PASSWORD=testing123 -p 31337:31337 \
  -v $(pwd)/../data:/data -v $(pwd)/../tls:/tls \
  flight-sql-rust -D /data/TPC-H-small.duckdb -T /tls/cert0.pem /tls/cert0.key
```

## Architecture

Single-file backend (`src/backend.rs`, ~1550 lines) implementing `FlightSqlService` trait:

- **Auth**: Tower middleware layer — Basic Auth issues JWT, Bearer validates (`src/auth.rs`)
- **Transactions**: `Arc<tokio::sync::Mutex<Connection>>` per transaction, `TransactionLockedStream` holds lock through DoGet stream lifetime
- **TTL cleanup**: Background tokio task (30s transaction TTL, 5s sweep interval)
- **Type mapping**: DuckDB C API (`libduckdb-sys`) for parameter schema, `duckdb-rs` native Arrow for data path
- **Config**: `clap` derive with env var support (`src/config.rs`)

### Key Dependencies

| Crate | Version | Purpose |
|-------|---------|---------|
| `arrow` / `arrow-flight` | 56 | Arrow IPC + Flight SQL protocol |
| `duckdb` / `libduckdb-sys` | 1.4.4 | Query engine (bundled) |
| `tonic` | 0.13 | gRPC server (TLS via `tls-ring`) |
| `tokio` | 1 | Async runtime |
| `jsonwebtoken` | 9 | JWT auth |
| `dashmap` | 6 | Concurrent HashMap |
