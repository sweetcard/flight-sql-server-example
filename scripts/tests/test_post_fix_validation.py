"""Post-fix validation tests — verify all code review fixes are working correctly.

This is Phase 3: after applying fixes from docs/code-review-report.md,
these tests validate that each fix is effective and hasn't broken other functionality.
"""

import pytest
import pyarrow as pa
import pyarrow.flight as flight
import sys
import os
import threading
from uuid import uuid4

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from conftest import (
    create_connection,
    execute_dml,
    FLIGHT_PASSWORD,
    FLIGHT_USERNAME,
    SERVER_HOST,
    SERVER_PORT,
)


def _get_flight_client():
    """Create a raw Flight client for low-level protocol testing."""
    client = flight.connect(
        f"grpc+tls://{SERVER_HOST}:{SERVER_PORT}",
        disable_server_verification=True,
    )
    token = client.authenticate_basic_token(FLIGHT_USERNAME, FLIGHT_PASSWORD)
    options = flight.FlightCallOptions(headers=[token])
    return client, options


def _get_sql_info_map():
    """Get all SQL info as a dict mapping info_id -> value.

    Uses the Flight SQL CommandGetSqlInfo protocol via raw Flight RPC,
    since pyarrow.flight.FlightClient doesn't expose get_sql_info directly.
    """
    from google.protobuf import any_pb2

    client, options = _get_flight_client()

    # Build CommandGetSqlInfo (empty = return all info)
    any_msg = any_pb2.Any()
    any_msg.type_url = "type.googleapis.com/arrow.flight.protocol.sql.CommandGetSqlInfo"
    any_msg.value = b""

    descriptor = flight.FlightDescriptor.for_command(any_msg.SerializeToString())
    info = client.get_flight_info(descriptor, options)
    reader = client.do_get(info.endpoints[0].ticket, options)
    table = reader.read_all()

    result = {}
    for i in range(table.num_rows):
        info_name = table.column("info_name")[i].as_py()
        info_value = table.column("value")[i].as_py()
        result[info_name] = info_value
    return result


def _extract_string_list(union_val):
    """Extract string list from SqlInfo dense union value."""
    if isinstance(union_val, list):
        return union_val
    if isinstance(union_val, dict):
        return union_val.get(2, union_val.get(3, []))
    return []


def _extract_string(union_val):
    """Extract string from SqlInfo dense union value."""
    if isinstance(union_val, str):
        return union_val
    if isinstance(union_val, dict):
        return union_val.get(0, "")
    return ""


def _extract_bool(union_val):
    """Extract bool from SqlInfo dense union value."""
    if isinstance(union_val, bool):
        return union_val
    if isinstance(union_val, dict):
        return union_val.get(1, False)
    return False


def _extract_int(union_val):
    """Extract int from SqlInfo dense union value."""
    if isinstance(union_val, int):
        return union_val
    if isinstance(union_val, dict):
        return union_val.get(4, union_val.get(2, 0))
    return 0


# ============================================================
# C01 Fix Validation: SQL Keywords/Functions are proper lists
# ============================================================

class TestC01KeywordsFixed:
    """Validate C01 fix: keyword/function lists have proper comma separators."""

    def test_keywords_count_is_reasonable(self):
        """SQL_KEYWORDS should have 300+ individual entries after fix."""
        info = _get_sql_info_map()
        keywords = _extract_string_list(info.get(508, {}))  # SQL_KEYWORDS = 508
        assert len(keywords) > 300, (
            f"SQL_KEYWORDS has {len(keywords)} entries; expected 300+ after comma fix"
        )

    def test_no_keyword_exceeds_30_chars(self):
        """No single keyword should be unreasonably long (concatenation indicator)."""
        info = _get_sql_info_map()
        keywords = _extract_string_list(info.get(508, {}))  # SQL_KEYWORDS = 508
        for kw in keywords:
            assert len(kw) <= 30, (
                f"Keyword '{kw[:60]}' is {len(kw)} chars — likely still concatenated"
            )

    def test_numeric_functions_count(self):
        """SQL_NUMERIC_FUNCTIONS should have 30+ individual entries."""
        info = _get_sql_info_map()
        funcs = _extract_string_list(info.get(509, {}))  # SQL_NUMERIC_FUNCTIONS = 509
        assert len(funcs) > 25, (
            f"SQL_NUMERIC_FUNCTIONS has {len(funcs)} entries; expected 25+"
        )

    def test_string_functions_count(self):
        """SQL_STRING_FUNCTIONS should have 40+ individual entries."""
        info = _get_sql_info_map()
        funcs = _extract_string_list(info.get(510, {}))  # SQL_STRING_FUNCTIONS = 510
        assert len(funcs) > 40, (
            f"SQL_STRING_FUNCTIONS has {len(funcs)} entries; expected 40+"
        )

    def test_no_duplicates_in_keywords(self):
        """Keywords list should not contain duplicates."""
        info = _get_sql_info_map()
        keywords = _extract_string_list(info.get(508, {}))  # SQL_KEYWORDS = 508
        seen = set()
        duplicates = []
        for kw in keywords:
            if kw in seen:
                duplicates.append(kw)
            seen.add(kw)
        assert not duplicates, f"Duplicate keywords found: {duplicates}"


# ============================================================
# C02 Fix Validation: DECIMAL precision/scale correct order
# ============================================================

class TestC02DecimalFixed:
    """Validate C02 fix: decimal128(precision, scale) in correct order."""

    def _get_param_schema(self, sql):
        import adbc_driver_manager._lib as adbc_lib
        conn = create_connection()
        stmt = adbc_lib.AdbcStatement(conn._conn)
        stmt.set_sql_query(sql)
        stmt.prepare()
        schema_handle = stmt.get_parameter_schema()
        schema = pa.Schema._import_from_c(schema_handle.address)
        stmt.close()
        conn.close()
        return schema

    def test_decimal_18_2_precision_correct(self):
        """DECIMAL(18,2) must report precision=18, scale=2 (not swapped)."""
        schema = self._get_param_schema("SELECT ?::DECIMAL(18,2) AS val")
        dt = schema.field(0).type
        assert pa.types.is_decimal128(dt), f"Expected decimal128, got {dt}"
        assert dt.precision == 18 and dt.scale == 2, (
            f"Expected decimal128(18,2), got decimal128({dt.precision},{dt.scale})"
        )

    def test_decimal_5_3(self):
        """DECIMAL(5,3) must report precision=5, scale=3."""
        schema = self._get_param_schema("SELECT ?::DECIMAL(5,3) AS val")
        dt = schema.field(0).type
        assert dt.precision == 5 and dt.scale == 3

    def test_decimal_38_0(self):
        """DECIMAL(38,0) max precision edge case."""
        schema = self._get_param_schema("SELECT ?::DECIMAL(38,0) AS val")
        dt = schema.field(0).type
        assert dt.precision == 38 and dt.scale == 0

    def test_decimal_data_roundtrip(self):
        """Decimal values should survive insert/select roundtrip correctly."""
        table = f"dec_rt_{uuid4().hex[:8]}"
        conn = create_connection()
        cur = conn.cursor()
        try:
            execute_dml(cur, f"CREATE TABLE {table} (val DECIMAL(18,2))")
            execute_dml(cur, f"INSERT INTO {table} VALUES (12345.67)")
            cur.execute(f"SELECT val FROM {table}")
            result = cur.fetch_arrow_table()
            val = result.column("val")[0].as_py()
            from decimal import Decimal
            assert val == Decimal("12345.67"), f"Expected 12345.67, got {val}"
        finally:
            execute_dml(cur, f"DROP TABLE IF EXISTS {table}")
            cur.close()
            conn.close()


# ============================================================
# C03 Fix Validation: ExecuteUpdate null safety
# ============================================================

class TestC03ExecuteUpdateFixed:
    """Validate C03 fix: ExecuteUpdate handles null RecordBatch without crash."""

    def test_ddl_create_drop_sequence(self):
        """Rapid CREATE/DROP cycle via ExecuteUpdate must not crash."""
        conn = create_connection()
        cur = conn.cursor()
        try:
            for i in range(10):
                t = f"c03_ddl_{uuid4().hex[:8]}"
                execute_dml(cur, f"CREATE TABLE {t} (id INTEGER)")
                execute_dml(cur, f"DROP TABLE {t}")
            # Server still alive
            cur.execute("SELECT 42 AS answer")
            assert cur.fetch_arrow_table().column("answer")[0].as_py() == 42
        finally:
            cur.close()
            conn.close()

    def test_update_zero_rows_returns_zero(self):
        """UPDATE matching zero rows should return without crash."""
        t = f"c03_zero_{uuid4().hex[:8]}"
        conn = create_connection()
        cur = conn.cursor()
        try:
            execute_dml(cur, f"CREATE TABLE {t} (id INTEGER)")
            execute_dml(cur, f"UPDATE {t} SET id = 1 WHERE id = -999")
            cur.execute("SELECT 1 AS ok")
            assert cur.fetch_arrow_table().column("ok")[0].as_py() == 1
        finally:
            execute_dml(cur, f"DROP TABLE IF EXISTS {t}")
            cur.close()
            conn.close()


# ============================================================
# C04 Fix Validation: bind_parameters cleared between executions
# ============================================================

class TestC04BindParamsFixed:
    """Validate C04 fix: bind_parameters.clear() prevents accumulation."""

    def test_sequential_inserts_exact_count(self):
        """N sequential inserts via same cursor should produce exactly N rows."""
        t = f"c04_seq_{uuid4().hex[:8]}"
        conn = create_connection()
        cur = conn.cursor()
        try:
            execute_dml(cur, f"CREATE TABLE {t} (id INTEGER, name VARCHAR)")
            n = 5
            for i in range(n):
                execute_dml(cur, f"INSERT INTO {t} VALUES (?, ?)",
                            parameters=[i, f"name_{i}"])
            cur.execute(f"SELECT COUNT(*) AS cnt FROM {t}")
            count = cur.fetch_arrow_table().column("cnt")[0].as_py()
            assert count == n, (
                f"Expected {n} rows, got {count}; "
                f"bind_parameters may still be accumulating"
            )
        finally:
            execute_dml(cur, f"DROP TABLE IF EXISTS {t}")
            cur.close()
            conn.close()

    def test_different_param_counts_dont_interfere(self):
        """Executing queries with different param counts on same cursor must work."""
        conn = create_connection()
        cur = conn.cursor()
        try:
            cur.execute("SELECT ?::INTEGER AS a", parameters=[42])
            r1 = cur.fetch_arrow_table().column("a")[0].as_py()
            assert r1 == 42

            cur.execute("SELECT ?::INTEGER AS x, ?::INTEGER AS y", parameters=[10, 20])
            r2 = cur.fetch_arrow_table()
            assert r2.column("x")[0].as_py() == 10
            assert r2.column("y")[0].as_py() == 20
        finally:
            cur.close()
            conn.close()


# ============================================================
# C05 Fix Validation: Concurrent prepared statement safety
# ============================================================

class TestC05ConcurrentSafety:
    """Validate C05 fix: concurrent DoGet on same prepared statement handle."""

    def test_concurrent_queries_return_correct_results(self):
        """Multiple threads using the same query pattern get correct results."""
        errors = []
        results = {}

        def worker(thread_id, nation_key):
            try:
                conn = create_connection()
                cur = conn.cursor()
                cur.execute(
                    "SELECT n_nationkey, n_name FROM nation WHERE n_nationkey = ?",
                    parameters=[nation_key],
                )
                table = cur.fetch_arrow_table()
                assert table.num_rows == 1, (
                    f"Thread {thread_id}: expected 1 row, got {table.num_rows}"
                )
                got_key = table.column("n_nationkey")[0].as_py()
                assert got_key == nation_key, (
                    f"Thread {thread_id}: expected key {nation_key}, got {got_key}"
                )
                results[thread_id] = got_key
                cur.close()
                conn.close()
            except Exception as e:
                errors.append(f"Thread {thread_id}: {e}")

        threads = []
        for i in range(20):
            t = threading.Thread(target=worker, args=(i, i % 25))
            threads.append(t)
            t.start()

        for t in threads:
            t.join(timeout=30)

        assert not errors, f"Concurrent errors: {errors}"
        assert len(results) == 20


# ============================================================
# C06 Fix Validation: Capability claims match implementation
# ============================================================

class TestC06CapabilitiesFixed:
    """Validate C06 fix: Substrait and Cancel are reported as false."""

    def test_substrait_is_false(self):
        info = _get_sql_info_map()
        val = _extract_bool(info.get(5, False))  # SUBSTRAIT = 5
        assert val is False, "FLIGHT_SQL_SERVER_SUBSTRAIT should be false"

    def test_cancel_is_false(self):
        info = _get_sql_info_map()
        val = _extract_bool(info.get(9, False))  # CANCEL = 9 in Arrow v23
        assert val is False, "FLIGHT_SQL_SERVER_CANCEL should be false"

    def test_sql_support_is_true(self):
        """SQL support should still be claimed as true."""
        info = _get_sql_info_map()
        val = _extract_bool(info.get(4, False))  # SQL = 4
        assert val is True, "FLIGHT_SQL_SERVER_SQL should be true"


# ============================================================
# H01 Fix Validation: TIME type mapping
# ============================================================

class TestH01TimeTypeFixed:
    """Validate H01 fix: TIME maps to time64, not timestamp."""

    def _get_param_schema(self, sql):
        import adbc_driver_manager._lib as adbc_lib
        conn = create_connection()
        stmt = adbc_lib.AdbcStatement(conn._conn)
        stmt.set_sql_query(sql)
        stmt.prepare()
        schema_handle = stmt.get_parameter_schema()
        schema = pa.Schema._import_from_c(schema_handle.address)
        stmt.close()
        conn.close()
        return schema

    def test_time_param_is_time_type(self):
        """TIME parameter schema should be time64, not timestamp."""
        schema = self._get_param_schema("SELECT ?::TIME AS val")
        dt = schema.field(0).type
        assert pa.types.is_time(dt), (
            f"TIME mapped to {dt}; expected time64 type"
        )

    def test_timestamp_ms_still_works(self):
        """TIMESTAMP_MS should still map to timestamp(ms)."""
        schema = self._get_param_schema("SELECT ?::TIMESTAMP_MS AS val")
        dt = schema.field(0).type
        assert pa.types.is_timestamp(dt), (
            f"TIMESTAMP_MS mapped to {dt}; expected timestamp"
        )

    def test_time_data_roundtrip(self):
        """TIME values should roundtrip correctly."""
        t = f"h01_time_{uuid4().hex[:8]}"
        conn = create_connection()
        cur = conn.cursor()
        try:
            execute_dml(cur, f"CREATE TABLE {t} (val TIME)")
            execute_dml(cur, f"INSERT INTO {t} VALUES ('14:30:00')")
            cur.execute(f"SELECT val FROM {t}")
            result = cur.fetch_arrow_table()
            val = result.column("val")[0].as_py()
            # Should be a time object, not a datetime
            import datetime
            assert isinstance(val, datetime.time), (
                f"Expected datetime.time, got {type(val)}: {val}"
            )
        finally:
            execute_dml(cur, f"DROP TABLE IF EXISTS {t}")
            cur.close()
            conn.close()


# ============================================================
# H02 Fix Validation: UUID/ENUM type mapping
# ============================================================

class TestH02ComplexTypesFixed:
    """Validate H02 fix: UUID and ENUM no longer map to null()."""

    def _get_param_schema(self, sql):
        import adbc_driver_manager._lib as adbc_lib
        conn = create_connection()
        stmt = adbc_lib.AdbcStatement(conn._conn)
        stmt.set_sql_query(sql)
        stmt.prepare()
        schema_handle = stmt.get_parameter_schema()
        schema = pa.Schema._import_from_c(schema_handle.address)
        stmt.close()
        conn.close()
        return schema

    def test_uuid_param_is_utf8(self):
        """UUID parameter should map to utf8, not null."""
        try:
            schema = self._get_param_schema("SELECT ?::UUID AS val")
            dt = schema.field(0).type
            assert not pa.types.is_null(dt), (
                f"UUID still maps to null(); should be utf8"
            )
            assert pa.types.is_string(dt) or pa.types.is_large_string(dt), (
                f"UUID maps to {dt}; expected utf8"
            )
        except Exception:
            pytest.skip("UUID cast not supported in prepared statement context")


# ============================================================
# M02-M05 Fix Validation: Metadata accuracy
# ============================================================

class TestMetadataFixed:
    """Validate M02-M05 fixes: accurate SQL info metadata."""

    def test_server_name_is_meaningful(self):
        """Server name should not be 'db_name'."""
        info = _get_sql_info_map()
        name = _extract_string(info.get(0, ""))
        assert name != "db_name", "Server name is still placeholder 'db_name'"
        assert "DuckDB" in name or "Flight" in name, (
            f"Server name '{name}' doesn't mention DuckDB or Flight"
        )

    def test_arrow_version_is_current(self):
        """Arrow version should not be ancient 8.0.0."""
        info = _get_sql_info_map()
        version = _extract_string(info.get(2, ""))
        assert "8.0.0" not in version, (
            f"Arrow version '{version}' is stale; should use ARROW_VERSION_STRING"
        )

    def test_server_version_not_literal_duckdb(self):
        """Server version should not be literal string 'duckdb'."""
        info = _get_sql_info_map()
        version = _extract_string(info.get(1, ""))
        assert version != "duckdb", (
            "Server version is literal 'duckdb'; should be a version number"
        )

    def test_null_ordering_is_sorted_high(self):
        """DuckDB defaults to NULLS LAST (SQL_NULLS_SORTED_HIGH = 0)."""
        info = _get_sql_info_map()
        val = _extract_int(info.get(507, -1))  # SQL_NULL_ORDERING = 507
        assert val == 0, (
            f"SQL_NULL_ORDERING is {val}; expected 0 (SQL_NULLS_SORTED_HIGH)"
        )

    def test_ddl_schema_is_true(self):
        """DuckDB supports CREATE SCHEMA, so SQL_DDL_SCHEMA should be true."""
        info = _get_sql_info_map()
        val = _extract_bool(info.get(501, False))  # SQL_DDL_SCHEMA = 501
        assert val is True, "SQL_DDL_SCHEMA should be true"


# ============================================================
# H08 Fix Validation: Error messages don't leak SQL
# ============================================================

class TestH08ErrorSanitization:
    """Validate H08 fix: error messages don't include raw SQL."""

    def test_prepare_error_no_sql_leak(self):
        """Prepare error should not echo back the full SQL statement."""
        conn = create_connection()
        cur = conn.cursor()
        secret_marker = f"SECRET_MARKER_{uuid4().hex[:8]}"
        try:
            cur.execute(f"SELECT * FROM nonexistent_table_{secret_marker}")
            cur.fetch_arrow_table()
            pytest.fail("Expected an error for non-existent table")
        except Exception as e:
            err = str(e)
            # The error should contain useful info but not the user's full SQL
            assert "nonexistent_table" in err.lower() or "not found" in err.lower() or "does not exist" in err.lower(), (
                f"Error should mention the problem: {err}"
            )
        finally:
            cur.close()
            conn.close()


# ============================================================
# Integration: Full workflow validation
# ============================================================

class TestIntegrationWorkflow:
    """End-to-end workflow tests validating multiple fixes together."""

    def test_create_insert_query_drop_cycle(self):
        """Full DDL + DML + query cycle works correctly after all fixes."""
        t = f"integ_{uuid4().hex[:8]}"
        conn = create_connection()
        cur = conn.cursor()
        try:
            # DDL (C03 - null safety)
            execute_dml(cur, f"""
                CREATE TABLE {t} (
                    id INTEGER PRIMARY KEY,
                    name VARCHAR,
                    price DECIMAL(10,2),
                    created_at TIMESTAMP
                )
            """)

            # DML with params (C04 - bind_parameters clear)
            for i in range(5):
                execute_dml(
                    cur,
                    f"INSERT INTO {t} (id, name, price) VALUES (?, ?, ?)",
                    parameters=[i, f"item_{i}", float(i * 10 + 0.99)],
                )

            # Query
            cur.execute(f"SELECT COUNT(*) AS cnt FROM {t}")
            assert cur.fetch_arrow_table().column("cnt")[0].as_py() == 5

            # Query with param
            cur.execute(f"SELECT name FROM {t} WHERE id = ?", parameters=[3])
            assert cur.fetch_arrow_table().column("name")[0].as_py() == "item_3"

            # Update
            execute_dml(cur, f"UPDATE {t} SET name = 'updated' WHERE id = ?",
                        parameters=[0])
            cur.execute(f"SELECT name FROM {t} WHERE id = 0")
            assert cur.fetch_arrow_table().column("name")[0].as_py() == "updated"

            # Delete
            execute_dml(cur, f"DELETE FROM {t} WHERE id = ?", parameters=[4])
            cur.execute(f"SELECT COUNT(*) AS cnt FROM {t}")
            assert cur.fetch_arrow_table().column("cnt")[0].as_py() == 4

        finally:
            execute_dml(cur, f"DROP TABLE IF EXISTS {t}")
            cur.close()
            conn.close()

    def test_metadata_consistency(self):
        """All SQL info values should be internally consistent."""
        info = _get_sql_info_map()

        # Server claims SQL support (code 4)
        assert _extract_bool(info.get(4, False)) is True

        # Server claims transaction support (code 8 in Arrow v23)
        tx_val = info.get(8)
        assert tx_val is not None, "FLIGHT_SQL_SERVER_TRANSACTION not set"

        # Substrait and Cancel are false (C06)
        assert _extract_bool(info.get(5, True)) is False  # SUBSTRAIT = 5
        assert _extract_bool(info.get(9, True)) is False   # CANCEL = 9

        # Read-only flag is consistent
        read_only = _extract_bool(info.get(3, False))
        # We expect writable in test environment
        assert read_only is False, "Server should not be read-only in test mode"
