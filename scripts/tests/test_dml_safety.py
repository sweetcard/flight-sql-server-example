"""DML safety tests — GetFlightInfo must not execute DML side effects."""

import pytest
from uuid import uuid4
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from conftest import create_connection, execute_dml, FLIGHT_PASSWORD, FLIGHT_USERNAME, SERVER_HOST, SERVER_PORT


def _encode_varint(value):
    """Encode an integer as a protobuf varint."""
    result = b""
    while value > 0x7F:
        result += bytes([0x80 | (value & 0x7F)])
        value >>= 7
    result += bytes([value & 0x7F])
    return result


def test_getflightinfo_no_side_effect():
    """GetFlightInfo for INSERT must not execute the INSERT."""
    import pyarrow.flight as flight

    table_name = f"dml_safety_{uuid4().hex[:8]}"
    conn = create_connection()
    cur = conn.cursor()
    try:
        execute_dml(cur, f"CREATE TABLE {table_name} (id INTEGER)")

        client = flight.connect(
            f"grpc+tls://{SERVER_HOST}:{SERVER_PORT}",
            disable_server_verification=True,
        )
        token = client.authenticate_basic_token(FLIGHT_USERNAME, FLIGHT_PASSWORD)
        options = flight.FlightCallOptions(headers=[token])

        # Build CommandStatementQuery protobuf for INSERT
        sql = f"INSERT INTO {table_name} VALUES (1)"
        sql_bytes = sql.encode("utf-8")
        cmd = b"\x0a" + _encode_varint(len(sql_bytes)) + sql_bytes
        type_url = b"type.googleapis.com/arrow.flight.protocol.sql.CommandStatementQuery"
        any_msg = (
            b"\x0a" + _encode_varint(len(type_url)) + type_url
            + b"\x12" + _encode_varint(len(cmd)) + cmd
        )

        # Call GetFlightInfo for an INSERT — should not execute it
        descriptor = flight.FlightDescriptor.for_command(any_msg)
        try:
            client.get_flight_info(descriptor, options)
        except Exception:
            pass  # Prepare may fail for INSERT, that's fine

        # Verify no rows were inserted
        cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
        assert cur.fetch_arrow_table().column("cnt")[0].as_py() == 0
    finally:
        execute_dml(cur, f"DROP TABLE IF EXISTS {table_name}")
        cur.close()
        conn.close()
