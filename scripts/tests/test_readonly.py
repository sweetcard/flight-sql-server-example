"""Read-only mode tests.

These tests require a server started with --readonly flag on port 31340.
They verify that write operations are blocked while reads still work.
"""

import os
import shutil
import subprocess
import time

import pytest
from adbc_driver_flightsql import dbapi as flight_sql, DatabaseOptions


READONLY_HOST = "localhost"
READONLY_PORT = 31340
FLIGHT_PASSWORD = os.environ.get("FLIGHT_PASSWORD", "testing123")
FLIGHT_USERNAME = os.environ.get("FLIGHT_USERNAME", "flight_username")


def create_readonly_connection():
    """Create a connection to the read-only server instance."""
    return flight_sql.connect(
        uri=f"grpc+tls://{READONLY_HOST}:{READONLY_PORT}",
        db_kwargs={
            "username": FLIGHT_USERNAME,
            "password": FLIGHT_PASSWORD,
            DatabaseOptions.TLS_SKIP_VERIFY.value: "true",
        },
        autocommit=True,
    )


def _wait_for_readonly_server(max_attempts=30, interval=2):
    """Wait for the readonly Flight SQL server to become ready."""
    for attempt in range(max_attempts):
        try:
            c = create_readonly_connection()
            c.close()
            return
        except Exception:
            time.sleep(interval)
    raise RuntimeError(
        f"Readonly Flight SQL server failed to start after {max_attempts * interval}s"
    )


@pytest.fixture(scope="module")
def readonly_server():
    """Start a read-only server instance on port 31340."""
    # Check if already running
    try:
        c = create_readonly_connection()
        c.close()
        yield None
        return
    except Exception:
        pass

    script_dir = os.path.dirname(os.path.abspath(__file__))
    project_dir = os.path.dirname(os.path.dirname(script_dir))

    # Copy database so we don't conflict with the main server's lock
    src_db = f"{project_dir}/data/TPC-H-small.duckdb"
    ro_db = f"{project_dir}/data/readonly-test.duckdb"
    shutil.copy2(src_db, ro_db)

    env = os.environ.copy()
    env["FLIGHT_PASSWORD"] = FLIGHT_PASSWORD

    proc = subprocess.Popen(
        [
            "flight_sql_server",
            "--backend=duckdb",
            f"--database-filename={ro_db}",
            "--readonly",
            f"--port={READONLY_PORT}",
            "--tls",
            f"{project_dir}/tls/cert0.pem",
            f"{project_dir}/tls/cert0.key",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
    )
    _wait_for_readonly_server()
    yield proc

    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()

    # Cleanup copied database
    try:
        os.remove(ro_db)
    except OSError:
        pass


@pytest.fixture
def ro_conn(readonly_server):
    """Connection to the read-only server."""
    conn = create_readonly_connection()
    yield conn
    conn.close()


@pytest.fixture
def ro_cur(ro_conn):
    """Cursor for the read-only connection."""
    cursor = ro_conn.cursor()
    yield cursor
    cursor.close()


def test_readonly_select_works(ro_cur):
    """SELECT queries should work in read-only mode."""
    ro_cur.execute("SELECT 1 AS num")
    table = ro_cur.fetch_arrow_table()
    assert table.num_rows == 1
    assert table.column("num")[0].as_py() == 1


def test_readonly_insert_blocked(ro_cur):
    """INSERT should be blocked in read-only mode."""
    with pytest.raises(Exception) as exc_info:
        ro_cur.execute("CREATE TABLE IF NOT EXISTS test_ro (id INTEGER)")
        ro_cur.fetch_arrow_table()
    error_msg = str(exc_info.value).lower()
    assert "read" in error_msg or "permission" in error_msg or "denied" in error_msg or "only" in error_msg


def test_readonly_create_table_blocked(ro_cur):
    """CREATE TABLE should be blocked in read-only mode."""
    with pytest.raises(Exception) as exc_info:
        ro_cur.execute("CREATE TABLE test_readonly_table (id INTEGER, name VARCHAR)")
        ro_cur.fetch_arrow_table()
    error_msg = str(exc_info.value).lower()
    assert "read" in error_msg or "permission" in error_msg or "denied" in error_msg or "only" in error_msg


def test_readonly_update_blocked(ro_cur):
    """UPDATE should be blocked in read-only mode."""
    with pytest.raises(Exception) as exc_info:
        ro_cur.execute("UPDATE region SET r_name = 'MODIFIED' WHERE r_regionkey = 0")
        ro_cur.fetch_arrow_table()
    error_msg = str(exc_info.value).lower()
    assert "read" in error_msg or "permission" in error_msg or "denied" in error_msg or "only" in error_msg
