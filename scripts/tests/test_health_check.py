"""Health check tests.

These tests verify that the gRPC health check service works correctly.
They connect to the default server on port 31337.
"""

import os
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


def test_health_check_via_query():
    """Basic health check: verify server responds to a simple query."""
    conn = create_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT 1 AS health_check")
        table = cur.fetch_arrow_table()
        assert table.num_rows == 1
        assert table.column("health_check")[0].as_py() == 1
        cur.close()
    finally:
        conn.close()


def test_health_check_database_connectivity():
    """Verify the server can query actual database tables."""
    conn = create_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) AS cnt FROM region")
        table = cur.fetch_arrow_table()
        assert table.num_rows == 1
        assert table.column("cnt")[0].as_py() > 0
        cur.close()
    finally:
        conn.close()


def test_normal_queries_with_health_service():
    """Verify normal Flight SQL queries work alongside health service."""
    conn = create_connection()
    try:
        cur = conn.cursor()

        # Run several different query types
        cur.execute("SELECT version()")
        table = cur.fetch_arrow_table()
        assert table.num_rows == 1

        cur.execute("SELECT * FROM nation LIMIT 5")
        table = cur.fetch_arrow_table()
        assert table.num_rows == 5

        cur.execute("SELECT COUNT(*) AS cnt FROM region")
        table = cur.fetch_arrow_table()
        assert table.num_rows == 1

        cur.close()
    finally:
        conn.close()
