"""Query timeout tests.

These tests require a server started with --query-timeout=2 on port 31341.
They verify that long-running queries are cancelled and short queries succeed.
"""

import os
import subprocess
import time

import pytest
from adbc_driver_flightsql import dbapi as flight_sql, DatabaseOptions


TIMEOUT_HOST = "localhost"
TIMEOUT_PORT = 31341
FLIGHT_PASSWORD = os.environ.get("FLIGHT_PASSWORD", "testing123")
FLIGHT_USERNAME = os.environ.get("FLIGHT_USERNAME", "flight_username")


def create_timeout_connection():
    """Create a connection to the timeout server instance."""
    return flight_sql.connect(
        uri=f"grpc+tls://{TIMEOUT_HOST}:{TIMEOUT_PORT}",
        db_kwargs={
            "username": FLIGHT_USERNAME,
            "password": FLIGHT_PASSWORD,
            DatabaseOptions.TLS_SKIP_VERIFY.value: "true",
        },
        autocommit=True,
    )


def _wait_for_timeout_server(max_attempts=30, interval=2):
    """Wait for the timeout Flight SQL server to become ready."""
    for attempt in range(max_attempts):
        try:
            c = create_timeout_connection()
            c.close()
            return
        except Exception:
            time.sleep(interval)
    raise RuntimeError(
        f"Timeout Flight SQL server failed to start after {max_attempts * interval}s"
    )


@pytest.fixture(scope="module")
def timeout_server():
    """Start a server with --query-timeout=2 on port 31341."""
    # Check if already running
    try:
        c = create_timeout_connection()
        c.close()
        yield None
        return
    except Exception:
        pass

    script_dir = os.path.dirname(os.path.abspath(__file__))
    project_dir = os.path.dirname(os.path.dirname(script_dir))

    env = os.environ.copy()
    env["FLIGHT_PASSWORD"] = FLIGHT_PASSWORD

    # Create a temporary database for timeout tests
    db_path = f"{project_dir}/data/timeout-test.duckdb"

    proc = subprocess.Popen(
        [
            "flight_sql_server",
            "--backend=duckdb",
            f"--database-filename={db_path}",
            "--query-timeout=2",
            f"--port={TIMEOUT_PORT}",
            "--tls",
            f"{project_dir}/tls/cert0.pem",
            f"{project_dir}/tls/cert0.key",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
    )
    _wait_for_timeout_server()
    yield proc

    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()

    # Cleanup temp database
    try:
        os.remove(db_path)
    except OSError:
        pass


@pytest.fixture
def to_conn(timeout_server):
    """Connection to the timeout server."""
    conn = create_timeout_connection()
    yield conn
    conn.close()


@pytest.fixture
def to_cur(to_conn):
    """Cursor for the timeout connection."""
    cursor = to_conn.cursor()
    yield cursor
    cursor.close()


def test_timeout_fast_query_ok(to_cur):
    """Fast queries should complete successfully within the timeout."""
    to_cur.execute("SELECT 1 AS num")
    table = to_cur.fetch_arrow_table()
    assert table.num_rows == 1


def test_timeout_slow_query_cancelled(to_cur):
    """A slow query should be cancelled by the timeout."""
    with pytest.raises(Exception) as exc_info:
        # Generate a very large cross join that will exceed 2 seconds
        to_cur.execute(
            "SELECT count(*) FROM range(10000000) t1(a) CROSS JOIN range(10000000) t2(b)"
        )
        to_cur.fetch_arrow_table()
    # The error should indicate cancellation/timeout/interruption
    error_msg = str(exc_info.value).lower()
    assert any(
        kw in error_msg
        for kw in ("timeout", "cancel", "interrupt", "exceeded", "statement_timeout")
    ), f"Expected timeout-related error, got: {error_msg}"


def test_timeout_recovery(to_cur):
    """After a timeout, the connection should still be usable."""
    # First, trigger a timeout
    try:
        to_cur.execute(
            "SELECT count(*) FROM range(10000000) t1(a) CROSS JOIN range(10000000) t2(b)"
        )
        to_cur.fetch_arrow_table()
    except Exception:
        pass  # Expected timeout

    # Then verify recovery with a fast query
    to_cur.execute("SELECT 42 AS recovery")
    table = to_cur.fetch_arrow_table()
    assert table.num_rows == 1
    assert table.column("recovery")[0].as_py() == 42
