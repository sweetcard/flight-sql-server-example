import os
import subprocess
import time
import signal
import sys

import pytest
from adbc_driver_flightsql import dbapi as flight_sql, DatabaseOptions

SERVER_HOST = "localhost"
SERVER_PORT = 31337
FLIGHT_PASSWORD = os.environ.get("FLIGHT_PASSWORD", "testing123")
FLIGHT_USERNAME = os.environ.get("FLIGHT_USERNAME", "flight_username")


def create_connection(autocommit=True, **kwargs):
    """Create an independent ADBC Flight SQL connection.

    By default, creates in autocommit=True mode for clean DDL/DML semantics.
    """
    db_kwargs = {
        "username": FLIGHT_USERNAME,
        "password": FLIGHT_PASSWORD,
        DatabaseOptions.TLS_SKIP_VERIFY.value: "true",
    }
    db_kwargs.update(kwargs)
    conn = flight_sql.connect(
        uri=f"grpc+tls://{SERVER_HOST}:{SERVER_PORT}",
        db_kwargs=db_kwargs,
        autocommit=autocommit,
    )
    return conn


def set_autocommit(conn, value):
    """Set autocommit on an ADBC connection (handles internal API)."""
    conn._conn.set_autocommit(value)
    conn._autocommit = value


def execute_dml(cur, sql, parameters=None):
    """Execute a DDL/DML statement and consume the result to ensure execution.

    In Flight SQL, DDL/DML statements are only executed when their results are
    fetched (via DoGet). This helper ensures the statement is actually executed.
    Raises on DML errors (constraint violations, conflicts, etc.).
    """
    if parameters:
        cur.execute(sql, parameters=parameters)
    else:
        cur.execute(sql)
    try:
        cur.fetch_arrow_table()
    except Exception as e:
        # DDL statements (CREATE/DROP/ALTER) may not return fetchable results.
        # DML errors (constraint violations, etc.) must propagate.
        err_msg = str(e).lower()
        if any(kw in err_msg for kw in ("constraint", "conflict", "violation",
                                         "duplicate", "error", "invalid")):
            raise
        pass  # Likely a benign "no result set" from DDL


def _wait_for_server(max_attempts=60, interval=2):
    """Wait for the Flight SQL server to become ready."""
    for attempt in range(max_attempts):
        try:
            c = create_connection()
            c.close()
            return
        except Exception:
            time.sleep(interval)
    raise RuntimeError(
        f"Flight SQL server failed to start after {max_attempts * interval}s"
    )


@pytest.fixture(scope="session")
def flight_server():
    """Session-scoped fixture: start Flight SQL Server if not already running."""
    # Check if server is already running
    try:
        c = create_connection()
        c.close()
        yield None  # Server already running externally
        return
    except Exception:
        pass

    # Start the server
    os.environ["FLIGHT_PASSWORD"] = FLIGHT_PASSWORD

    script_dir = os.path.dirname(os.path.abspath(__file__))
    project_dir = os.path.dirname(script_dir)

    proc = subprocess.Popen(
        [
            "flight_sql_server",
            "--backend=duckdb",
            f"--database-filename={project_dir}/data/TPC-H-small.duckdb",
            "--tls",
            f"{project_dir}/tls/cert0.pem",
            f"{project_dir}/tls/cert0.key",
            "--print-queries",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    _wait_for_server()
    yield proc

    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


@pytest.fixture
def conn(flight_server):
    """Function-scoped: one new connection per test (autocommit=True by default)."""
    connection = create_connection(autocommit=True)
    yield connection
    connection.close()


@pytest.fixture
def cur(conn):
    """Function-scoped: cursor from conn."""
    cursor = conn.cursor()
    yield cursor
    cursor.close()
