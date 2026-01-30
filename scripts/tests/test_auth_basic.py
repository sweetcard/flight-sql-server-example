"""Basic authentication tests."""

import pytest
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from conftest import create_connection, FLIGHT_PASSWORD, FLIGHT_USERNAME, SERVER_HOST, SERVER_PORT
from adbc_driver_flightsql import dbapi as flight_sql, DatabaseOptions


def test_basic_auth_success():
    """Correct credentials connect successfully."""
    conn = create_connection()
    cur = conn.cursor()
    cur.execute("SELECT 1 AS val")
    table = cur.fetch_arrow_table()
    assert table.num_rows == 1
    cur.close()
    conn.close()


def test_basic_auth_wrong_password():
    """Wrong password raises error."""
    with pytest.raises(Exception):
        conn = flight_sql.connect(
            uri=f"grpc+tls://{SERVER_HOST}:{SERVER_PORT}",
            db_kwargs={
                "username": FLIGHT_USERNAME,
                "password": "wrong_password_xyz",
                DatabaseOptions.TLS_SKIP_VERIFY.value: "true",
            },
        )
        cur = conn.cursor()
        cur.execute("SELECT 1")
        cur.fetch_arrow_table()


def test_basic_auth_wrong_username():
    """Wrong username raises error."""
    with pytest.raises(Exception):
        conn = flight_sql.connect(
            uri=f"grpc+tls://{SERVER_HOST}:{SERVER_PORT}",
            db_kwargs={
                "username": "wrong_user_xyz",
                "password": FLIGHT_PASSWORD,
                DatabaseOptions.TLS_SKIP_VERIFY.value: "true",
            },
        )
        cur = conn.cursor()
        cur.execute("SELECT 1")
        cur.fetch_arrow_table()


def test_auth_after_reconnect():
    """Reconnection with correct credentials works."""
    for _ in range(3):
        conn = create_connection()
        cur = conn.cursor()
        cur.execute("SELECT 1 AS val")
        table = cur.fetch_arrow_table()
        assert table.num_rows == 1
        cur.close()
        conn.close()
