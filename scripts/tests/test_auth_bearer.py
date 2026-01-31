"""Bearer token authentication tests — uses pyarrow.flight low-level API."""

import pytest
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from conftest import FLIGHT_PASSWORD, FLIGHT_USERNAME, SERVER_HOST, SERVER_PORT


def _get_flight_client():
    """Create a pyarrow.flight client."""
    import pyarrow.flight as flight

    return flight.connect(
        f"grpc+tls://{SERVER_HOST}:{SERVER_PORT}",
        disable_server_verification=True,
    )


def test_bearer_token_flow():
    """Basic auth -> get bearer token -> use token for subsequent query."""
    import pyarrow.flight as flight

    client = _get_flight_client()

    # Authenticate with Basic credentials to get a bearer token
    token_pair = client.authenticate_basic_token(FLIGHT_USERNAME, FLIGHT_PASSWORD)
    assert token_pair is not None
    assert len(token_pair) == 2

    # Verify the token looks like a Bearer token
    header_key = token_pair[0]
    header_val = token_pair[1]
    assert header_key == b"authorization" or header_key == "authorization"
    assert b"Bearer " in (header_val if isinstance(header_val, bytes) else header_val.encode())

    # Use the bearer token to execute a query via raw Flight API
    # Build a CommandStatementQuery protobuf descriptor
    from google.protobuf import any_pb2
    import struct

    # CommandStatementQuery protobuf: field 1 (string) = SQL query
    sql = "SELECT 1 AS val"
    sql_bytes = sql.encode("utf-8")
    # Protobuf wire format: field 1, wire type 2 (length-delimited)
    cmd = b"\x0a" + _encode_varint(len(sql_bytes)) + sql_bytes

    # Wrap in Any type for FlightDescriptor
    type_url = b"type.googleapis.com/arrow.flight.protocol.sql.CommandStatementQuery"
    # Any protobuf: field 1 = type_url, field 2 = value
    any_msg = b"\x0a" + _encode_varint(len(type_url)) + type_url + b"\x12" + _encode_varint(len(cmd)) + cmd

    options = flight.FlightCallOptions(headers=[token_pair])
    descriptor = flight.FlightDescriptor.for_command(any_msg)
    info = client.get_flight_info(descriptor, options)
    assert len(info.endpoints) > 0

    # Fetch results using the token
    reader = client.do_get(info.endpoints[0].ticket, options)
    table = reader.read_all()
    assert table.num_rows == 1
    assert table.column("val")[0].as_py() == 1


def test_invalid_bearer_rejected():
    """Fake bearer token should be rejected."""
    import pyarrow.flight as flight

    client = _get_flight_client()
    fake_token = (b"authorization", b"Bearer invalid.fake.token")
    options = flight.FlightCallOptions(headers=[fake_token])

    # Build a simple CommandStatementQuery descriptor
    sql = "SELECT 1"
    sql_bytes = sql.encode("utf-8")
    cmd = b"\x0a" + _encode_varint(len(sql_bytes)) + sql_bytes
    type_url = b"type.googleapis.com/arrow.flight.protocol.sql.CommandStatementQuery"
    any_msg = b"\x0a" + _encode_varint(len(type_url)) + type_url + b"\x12" + _encode_varint(len(cmd)) + cmd

    descriptor = flight.FlightDescriptor.for_command(any_msg)

    with pytest.raises(flight.FlightUnauthenticatedError):
        client.get_flight_info(descriptor, options)


def test_forged_token_rejected():
    """A forged JWT token (valid structure, wrong signature) should be rejected."""
    import pyarrow.flight as flight
    import base64
    import json

    client = _get_flight_client()

    # Create a valid-looking JWT with wrong signature
    header = base64.urlsafe_b64encode(
        json.dumps({"alg": "HS256", "typ": "JWT"}).encode()
    ).rstrip(b"=")
    payload = base64.urlsafe_b64encode(
        json.dumps({"sub": "flight_username", "exp": 9999999999}).encode()
    ).rstrip(b"=")
    signature = base64.urlsafe_b64encode(b"forged_signature_data").rstrip(b"=")
    forged_jwt = header + b"." + payload + b"." + signature

    fake_token = (b"authorization", b"Bearer " + forged_jwt)
    options = flight.FlightCallOptions(headers=[fake_token])

    sql = "SELECT 1"
    sql_bytes = sql.encode("utf-8")
    cmd = b"\x0a" + _encode_varint(len(sql_bytes)) + sql_bytes
    type_url = b"type.googleapis.com/arrow.flight.protocol.sql.CommandStatementQuery"
    any_msg = (
        b"\x0a" + _encode_varint(len(type_url)) + type_url
        + b"\x12" + _encode_varint(len(cmd)) + cmd
    )

    descriptor = flight.FlightDescriptor.for_command(any_msg)

    with pytest.raises(flight.FlightUnauthenticatedError):
        client.get_flight_info(descriptor, options)


def test_expired_token_rejected():
    """An expired JWT token should be rejected."""
    import pyarrow.flight as flight
    import base64
    import json

    client = _get_flight_client()

    # Create a JWT with an expired timestamp (year 2000)
    header = base64.urlsafe_b64encode(
        json.dumps({"alg": "HS256", "typ": "JWT"}).encode()
    ).rstrip(b"=")
    payload = base64.urlsafe_b64encode(
        json.dumps({"sub": "flight_username", "exp": 946684800}).encode()
    ).rstrip(b"=")
    signature = base64.urlsafe_b64encode(b"expired_signature").rstrip(b"=")
    expired_jwt = header + b"." + payload + b"." + signature

    fake_token = (b"authorization", b"Bearer " + expired_jwt)
    options = flight.FlightCallOptions(headers=[fake_token])

    sql = "SELECT 1"
    sql_bytes = sql.encode("utf-8")
    cmd = b"\x0a" + _encode_varint(len(sql_bytes)) + sql_bytes
    type_url = b"type.googleapis.com/arrow.flight.protocol.sql.CommandStatementQuery"
    any_msg = (
        b"\x0a" + _encode_varint(len(type_url)) + type_url
        + b"\x12" + _encode_varint(len(cmd)) + cmd
    )

    descriptor = flight.FlightDescriptor.for_command(any_msg)

    with pytest.raises(flight.FlightUnauthenticatedError):
        client.get_flight_info(descriptor, options)


def _encode_varint(value):
    """Encode an integer as a protobuf varint."""
    result = b""
    while value > 0x7F:
        result += bytes([0x80 | (value & 0x7F)])
        value >>= 7
    result += bytes([value & 0x7F])
    return result
