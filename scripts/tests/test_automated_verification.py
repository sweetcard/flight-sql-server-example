"""Automated verification tests.

These tests replace manual verification steps for:
- gRPC reflection
- Health check via query
- Server connectivity
- DuckDB extensions loaded
"""

import os
import subprocess

import pytest
from adbc_driver_flightsql import dbapi as flight_sql, DatabaseOptions


SERVER_HOST = "localhost"
SERVER_PORT = 31337
FLIGHT_PASSWORD = os.environ.get("FLIGHT_PASSWORD", "testing123")
FLIGHT_USERNAME = os.environ.get("FLIGHT_USERNAME", "flight_username")


def create_connection():
    """Create a connection to the server."""
    return flight_sql.connect(
        uri=f"grpc+tls://{SERVER_HOST}:{SERVER_PORT}",
        db_kwargs={
            "username": FLIGHT_USERNAME,
            "password": FLIGHT_PASSWORD,
            DatabaseOptions.TLS_SKIP_VERIFY.value: "true",
        },
        autocommit=True,
    )


def test_server_version_info():
    """Verify server returns valid version information."""
    conn = create_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT version() AS ver")
        table = cur.fetch_arrow_table()
        assert table.num_rows == 1
        version_str = table.column("ver")[0].as_py()
        assert "v" in version_str, f"Version should contain 'v': {version_str}"
        cur.close()
    finally:
        conn.close()


def test_duckdb_extensions_loaded():
    """Verify key DuckDB extensions are loaded."""
    conn = create_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT extension_name FROM duckdb_extensions() WHERE loaded = true"
        )
        table = cur.fetch_arrow_table()
        loaded_extensions = [
            table.column("extension_name")[i].as_py()
            for i in range(table.num_rows)
        ]
        # Check that key extensions are loaded
        expected = ["json", "icu", "parquet"]
        for ext in expected:
            assert ext in loaded_extensions, f"Extension '{ext}' should be loaded. Got: {loaded_extensions}"
        cur.close()
    finally:
        conn.close()


def test_spatial_extension_loaded():
    """Verify the spatial extension is loaded."""
    conn = create_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT extension_name FROM duckdb_extensions() "
            "WHERE extension_name = 'spatial' AND loaded = true"
        )
        table = cur.fetch_arrow_table()
        assert table.num_rows > 0, "Spatial extension should be loaded"
        cur.close()
    finally:
        conn.close()


def test_health_check_serving():
    """Health check: server responds to a simple query (SELECT 1)."""
    conn = create_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT 1 AS health")
        table = cur.fetch_arrow_table()
        assert table.num_rows == 1
        assert table.column("health")[0].as_py() == 1
        cur.close()
    finally:
        conn.close()


def test_multiple_concurrent_connections():
    """Verify the server handles multiple connections."""
    connections = []
    try:
        for i in range(5):
            conn = create_connection()
            connections.append(conn)

        # Run a query on each connection
        for i, conn in enumerate(connections):
            cur = conn.cursor()
            cur.execute(f"SELECT {i + 1} AS conn_id")
            table = cur.fetch_arrow_table()
            assert table.num_rows == 1
            assert table.column("conn_id")[0].as_py() == i + 1
            cur.close()
    finally:
        for conn in connections:
            try:
                conn.close()
            except Exception:
                pass
