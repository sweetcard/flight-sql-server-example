"""Transaction hardening tests — direct Flight protocol verification.

Tests per-transaction serialization (mutex), EndTransaction/stream racing,
TTL cleanup, and resource limit enforcement using raw pyarrow.flight protocol.
"""

import threading
import time
import pytest
from uuid import uuid4
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from conftest import (
    create_connection, execute_dml,
    FLIGHT_PASSWORD, FLIGHT_USERNAME, SERVER_HOST, SERVER_PORT,
)


# ── Protobuf encoding helpers ────────────────────────────────────────────────

def _encode_varint(value):
    result = b""
    while value > 0x7F:
        result += bytes([0x80 | (value & 0x7F)])
        value >>= 7
    result += bytes([value & 0x7F])
    return result


def _decode_varint(data, offset=0):
    value = 0
    shift = 0
    while True:
        byte = data[offset]
        offset += 1
        value |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            break
        shift += 7
    return value, offset


def _parse_fields(data):
    """Parse protobuf fields from serialized data. Returns {field_num: bytes}."""
    fields = {}
    idx = 0
    while idx < len(data):
        tag = data[idx]
        idx += 1
        field_number = tag >> 3
        wire_type = tag & 0x07
        if wire_type == 2:  # Length-delimited
            length, idx = _decode_varint(data, idx)
            fields[field_number] = data[idx:idx + length]
            idx += length
        elif wire_type == 0:  # Varint
            val, idx = _decode_varint(data, idx)
            fields[field_number] = val
    return fields


def _parse_transaction_id(body):
    """Extract transaction_id from Any-wrapped ActionBeginTransactionResult."""
    data = bytes(body)
    # Unwrap google.protobuf.Any: field 1=type_url, field 2=value
    any_fields = _parse_fields(data)
    inner = any_fields.get(2, data)  # field 2 is the inner message; fallback to raw
    # Parse ActionBeginTransactionResult: field 1=transaction_id
    inner_fields = _parse_fields(inner)
    if 1 not in inner_fields:
        raise ValueError("No transaction_id in BeginTransaction response")
    return inner_fields[1].decode("utf-8")


def _wrap_any(type_name, inner=b""):
    """Wrap a protobuf message in google.protobuf.Any."""
    type_url = f"type.googleapis.com/{type_name}".encode("utf-8")
    msg = b"\x0a" + _encode_varint(len(type_url)) + type_url
    if inner:
        msg += b"\x12" + _encode_varint(len(inner)) + inner
    return msg


def _build_begin_txn_body():
    """ActionBeginTransactionRequest wrapped in Any (no fields)."""
    return _wrap_any("arrow.flight.protocol.sql.ActionBeginTransactionRequest")


def _build_end_txn_body(txn_id, action):
    """ActionEndTransactionRequest wrapped in Any.
    action: 1=COMMIT, 2=ROLLBACK
    """
    txn_bytes = txn_id.encode("utf-8")
    inner = (b"\x0a" + _encode_varint(len(txn_bytes)) + txn_bytes
             + b"\x10" + _encode_varint(action))
    return _wrap_any("arrow.flight.protocol.sql.ActionEndTransactionRequest",
                     inner)


def _build_query_cmd(sql, txn_id=""):
    """CommandStatementQuery wrapped in google.protobuf.Any.
    Fields: 1=query (string), 2=transaction_id (bytes).
    Note: Arrow C++ uses field 2 (not 3) for transaction_id.
    """
    sql_bytes = sql.encode("utf-8")
    cmd = b"\x0a" + _encode_varint(len(sql_bytes)) + sql_bytes
    if txn_id:
        txn_bytes = txn_id.encode("utf-8")
        cmd += b"\x12" + _encode_varint(len(txn_bytes)) + txn_bytes
    type_url = b"type.googleapis.com/arrow.flight.protocol.sql.CommandStatementQuery"
    return (b"\x0a" + _encode_varint(len(type_url)) + type_url
            + b"\x12" + _encode_varint(len(cmd)) + cmd)


# ── Flight client helpers ─────────────────────────────────────────────────────

def _make_client():
    """Create and authenticate a pyarrow.flight client."""
    import pyarrow.flight as flight
    client = flight.connect(
        f"grpc+tls://{SERVER_HOST}:{SERVER_PORT}",
        disable_server_verification=True,
    )
    token = client.authenticate_basic_token(FLIGHT_USERNAME, FLIGHT_PASSWORD)
    options = flight.FlightCallOptions(headers=[token])
    return client, options


def _begin_txn(client, options):
    import pyarrow.flight as flight
    body = _build_begin_txn_body()
    results = list(client.do_action(flight.Action("BeginTransaction", body),
                                    options=options))
    return _parse_transaction_id(results[0].body)


def _end_txn(client, options, txn_id, commit=True):
    import pyarrow.flight as flight
    body = _build_end_txn_body(txn_id, 1 if commit else 2)
    list(client.do_action(flight.Action("EndTransaction", body),
                          options=options))


def _get_ticket(client, options, sql, txn_id=""):
    import pyarrow.flight as flight
    cmd = _build_query_cmd(sql, txn_id)
    info = client.get_flight_info(
        flight.FlightDescriptor.for_command(cmd), options=options)
    return info.endpoints[0].ticket


def _exec_in_txn(client, options, txn_id, sql):
    """Execute SQL in a transaction via GetFlightInfo + DoGet."""
    ticket = _get_ticket(client, options, sql, txn_id)
    reader = client.do_get(ticket, options=options)
    return reader.read_all()


# ═══════════════════════════════════════════════════════════════════════════════
# Point 4: Transaction resource limit boundary
# ═══════════════════════════════════════════════════════════════════════════════

class TestTransactionLimitBoundary:
    """Verify transaction resource limits and cleanup."""

    @pytest.mark.timeout(60)
    def test_rapid_create_destroy_cycle(self):
        """200 rapid BeginTransaction -> EndTransaction cycles all succeed."""
        client, options = _make_client()
        for _ in range(200):
            txn_id = _begin_txn(client, options)
            _end_txn(client, options, txn_id, commit=False)

    @pytest.mark.timeout(60)
    def test_many_concurrent_transactions(self):
        """Accumulate 500 open transactions, verify they work, then clean up."""
        client, options = _make_client()
        txn_ids = []
        try:
            for _ in range(500):
                txn_ids.append(_begin_txn(client, options))
            # Verify a sample work
            for txn_id in txn_ids[::100]:
                _exec_in_txn(client, options, txn_id, "SELECT 1 AS val")
        finally:
            for txn_id in txn_ids:
                try:
                    _end_txn(client, options, txn_id, commit=False)
                except Exception:
                    pass

    @pytest.mark.timeout(60)
    def test_existing_transactions_survive_rejection(self):
        """After resource pressure, previously opened transactions still work."""
        client, options = _make_client()
        sentinel = _begin_txn(client, options)
        extras = []
        try:
            for _ in range(500):
                extras.append(_begin_txn(client, options))
        except Exception:
            pass  # OK if we hit a limit
        try:
            result = _exec_in_txn(client, options, sentinel, "SELECT 42 AS val")
            assert result.column("val")[0].as_py() == 42
        finally:
            try:
                _end_txn(client, options, sentinel, commit=False)
            except Exception:
                pass
            for txn_id in extras:
                try:
                    _end_txn(client, options, txn_id, commit=False)
                except Exception:
                    pass

    @pytest.mark.timeout(60)
    def test_ttl_cleanup_reclaims_slots(self):
        """Abandoned transactions are auto-rolled back after TTL (30s)."""
        client, options = _make_client()
        abandoned = _begin_txn(client, options)

        # Wait for TTL (30s) + cleanup interval (5s) + margin
        time.sleep(40)

        # Abandoned transaction should be expired
        with pytest.raises(Exception) as exc_info:
            _exec_in_txn(client, options, abandoned, "SELECT 1")
        assert any(kw in str(exc_info.value).lower()
                   for kw in ("unknown", "not found", "key")), (
            f"Unexpected error: {exc_info.value}"
        )

        # New transactions still work
        new_txn = _begin_txn(client, options)
        _exec_in_txn(client, options, new_txn, "SELECT 1 AS val")
        _end_txn(client, options, new_txn, commit=False)


# ═══════════════════════════════════════════════════════════════════════════════
# Point 1: Same-transaction concurrent operation serialization
# ═══════════════════════════════════════════════════════════════════════════════

class TestConcurrentOperationSerialization:
    """Verify concurrent operations on the same transaction are serialized."""

    @pytest.mark.timeout(60)
    def test_concurrent_doget_serialized(self):
        """Two DoGet on the same txn: second waits for first (lock held by stream).

        Thread A streams a large result (TransactionLockedStream holds mutex).
        Thread B starts a tiny query on the SAME txn — blocked until A finishes.
        """
        client, options = _make_client()
        txn_id = _begin_txn(client, options)
        try:
            # Prepare tickets sequentially (GetFlightInfo is brief)
            large_ticket = _get_ticket(
                client, options,
                "SELECT * FROM range(2000000) t(id)", txn_id)
            small_ticket = _get_ticket(
                client, options, "SELECT 42 AS val", txn_id)

            timing = {}
            results = {}
            errors = []

            def stream(name, ticket):
                try:
                    c, opts = _make_client()
                    t0 = time.monotonic()
                    reader = c.do_get(ticket, options=opts)
                    table = reader.read_all()
                    t1 = time.monotonic()
                    timing[name] = (t0, t1)
                    results[name] = table.num_rows
                except Exception as e:
                    errors.append((name, e))

            t_large = threading.Thread(target=stream, args=("large", large_ticket))
            t_small = threading.Thread(target=stream, args=("small", small_ticket))

            t_large.start()
            time.sleep(0.2)  # Let large query acquire the lock
            t_small.start()

            t_large.join(timeout=30)
            t_small.join(timeout=30)

            assert not errors, f"Errors: {errors}"
            assert results["large"] == 2000000
            assert results["small"] == 1

            # Serialization: small must finish after large
            # (small takes <50ms alone, but was blocked by large's stream)
            assert timing["small"][1] >= timing["large"][1] - 0.5, (
                f"Small ended before large — missing serialization? "
                f"large={timing['large']}, small={timing['small']}"
            )
        finally:
            try:
                _end_txn(client, options, txn_id, commit=False)
            except Exception:
                pass

    @pytest.mark.timeout(60)
    def test_concurrent_reads_consistent(self):
        """Concurrent reads on the same txn all see consistent data."""
        table_name = f"txn_consist_{uuid4().hex[:8]}"
        setup = create_connection()
        cur = setup.cursor()
        execute_dml(cur, f"CREATE TABLE {table_name} (id INTEGER)")
        cur.close()
        setup.close()

        client, options = _make_client()
        txn_id = _begin_txn(client, options)
        try:
            for i in range(10):
                _exec_in_txn(client, options, txn_id,
                             f"INSERT INTO {table_name} VALUES ({i})")

            errors = []
            counts = []

            def read_count():
                try:
                    c, opts = _make_client()
                    ticket = _get_ticket(
                        c, opts,
                        f"SELECT COUNT(*) AS cnt FROM {table_name}", txn_id)
                    reader = c.do_get(ticket, options=opts)
                    table = reader.read_all()
                    counts.append(table.column("cnt")[0].as_py())
                except Exception as e:
                    errors.append(e)

            threads = [threading.Thread(target=read_count) for _ in range(5)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=15)

            assert not errors, f"Errors: {errors}"
            for c in counts:
                assert c == 10, f"Expected 10, got {c}"

            _end_txn(client, options, txn_id, commit=True)
        except Exception:
            try:
                _end_txn(client, options, txn_id, commit=False)
            except Exception:
                pass
            raise
        finally:
            cleanup = create_connection()
            cur = cleanup.cursor()
            execute_dml(cur, f"DROP TABLE IF EXISTS {table_name}")
            cur.close()
            cleanup.close()


# ═══════════════════════════════════════════════════════════════════════════════
# Point 2: EndTransaction races with streaming
# ═══════════════════════════════════════════════════════════════════════════════

class TestEndTransactionStreamRace:
    """Verify EndTransaction waits for in-flight streaming operations."""

    @pytest.mark.timeout(60)
    def test_commit_waits_for_active_stream(self):
        """COMMIT sent while streaming waits, then commits successfully."""
        table_name = f"txn_race_{uuid4().hex[:8]}"
        setup = create_connection()
        cur = setup.cursor()
        execute_dml(cur, f"CREATE TABLE {table_name} (id INTEGER)")
        cur.close()
        setup.close()

        client, options = _make_client()
        txn_id = _begin_txn(client, options)

        try:
            _exec_in_txn(client, options, txn_id,
                         f"INSERT INTO {table_name} SELECT * FROM range(50)")

            # Large streaming query holds the txn lock
            stream_ticket = _get_ticket(
                client, options, "SELECT * FROM range(2000000) t(id)", txn_id)

            timing = {}
            errors = []

            def do_stream():
                try:
                    c, opts = _make_client()
                    t0 = time.monotonic()
                    reader = c.do_get(stream_ticket, options=opts)
                    reader.read_all()
                    t1 = time.monotonic()
                    timing["stream"] = (t0, t1)
                except Exception as e:
                    errors.append(("stream", e))

            def do_commit():
                try:
                    c, opts = _make_client()
                    t0 = time.monotonic()
                    _end_txn(c, opts, txn_id, commit=True)
                    t1 = time.monotonic()
                    timing["commit"] = (t0, t1)
                except Exception as e:
                    errors.append(("commit", e))

            t_stream = threading.Thread(target=do_stream)
            t_commit = threading.Thread(target=do_commit)

            t_stream.start()
            time.sleep(0.2)  # Let stream acquire lock
            t_commit.start()

            t_stream.join(timeout=30)
            t_commit.join(timeout=30)

            assert not errors, f"Errors: {errors}"

            # COMMIT completed after stream finished
            assert timing["commit"][1] >= timing["stream"][1] - 0.5, (
                f"COMMIT before stream end — race? "
                f"stream={timing['stream']}, commit={timing['commit']}"
            )

            # Data was committed
            verify = create_connection()
            cur = verify.cursor()
            cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
            assert cur.fetch_arrow_table().column("cnt")[0].as_py() == 50
            execute_dml(cur, f"DROP TABLE IF EXISTS {table_name}")
            cur.close()
            verify.close()

        except Exception:
            try:
                _end_txn(client, options, txn_id, commit=False)
            except Exception:
                pass
            c = create_connection()
            cur = c.cursor()
            execute_dml(cur, f"DROP TABLE IF EXISTS {table_name}")
            cur.close()
            c.close()
            raise

    @pytest.mark.timeout(60)
    def test_rollback_waits_for_active_stream(self):
        """ROLLBACK sent while streaming waits, then discards changes."""
        table_name = f"txn_rb_race_{uuid4().hex[:8]}"
        setup = create_connection()
        cur = setup.cursor()
        execute_dml(cur, f"CREATE TABLE {table_name} (id INTEGER)")
        cur.close()
        setup.close()

        client, options = _make_client()
        txn_id = _begin_txn(client, options)

        try:
            _exec_in_txn(client, options, txn_id,
                         f"INSERT INTO {table_name} SELECT * FROM range(50)")

            stream_ticket = _get_ticket(
                client, options, "SELECT * FROM range(2000000) t(id)", txn_id)

            timing = {}
            errors = []

            def do_stream():
                try:
                    c, opts = _make_client()
                    t0 = time.monotonic()
                    reader = c.do_get(stream_ticket, options=opts)
                    reader.read_all()
                    t1 = time.monotonic()
                    timing["stream"] = (t0, t1)
                except Exception as e:
                    errors.append(("stream", e))

            def do_rollback():
                try:
                    c, opts = _make_client()
                    t0 = time.monotonic()
                    _end_txn(c, opts, txn_id, commit=False)
                    t1 = time.monotonic()
                    timing["rollback"] = (t0, t1)
                except Exception as e:
                    errors.append(("rollback", e))

            t_stream = threading.Thread(target=do_stream)
            t_rb = threading.Thread(target=do_rollback)

            t_stream.start()
            time.sleep(0.2)
            t_rb.start()

            t_stream.join(timeout=30)
            t_rb.join(timeout=30)

            assert not errors, f"Errors: {errors}"

            assert timing["rollback"][1] >= timing["stream"][1] - 0.5, (
                f"ROLLBACK before stream end — race?"
            )

            # Data was rolled back
            verify = create_connection()
            cur = verify.cursor()
            cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
            assert cur.fetch_arrow_table().column("cnt")[0].as_py() == 0
            execute_dml(cur, f"DROP TABLE IF EXISTS {table_name}")
            cur.close()
            verify.close()

        except Exception:
            try:
                _end_txn(client, options, txn_id, commit=False)
            except Exception:
                pass
            c = create_connection()
            cur = c.cursor()
            execute_dml(cur, f"DROP TABLE IF EXISTS {table_name}")
            cur.close()
            c.close()
            raise
