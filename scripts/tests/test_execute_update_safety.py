"""ExecuteUpdate safety tests — verify no crashes on edge cases.

Targets review findings:
- C03: ExecuteUpdate must not crash on null RecordBatch (DDL, empty results)
- C04: bind_parameters must be cleared between executions
"""

import pytest
from uuid import uuid4
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from conftest import create_connection, execute_dml


class TestExecuteUpdateSafety:
    """C03: ExecuteUpdate should handle DDL and empty results without crashing."""

    def test_create_drop_table_no_crash(self):
        """CREATE and DROP TABLE via update path must not crash the server."""
        table_name = f"eu_ddl_{uuid4().hex[:8]}"
        conn = create_connection()
        cur = conn.cursor()
        try:
            execute_dml(cur, f"CREATE TABLE {table_name} (id INTEGER)")
            # If the server crashes on ExecuteUpdate with null RecordBatch,
            # the next query will fail with connection error
            cur.execute("SELECT 1 AS alive")
            table = cur.fetch_arrow_table()
            assert table.column("alive")[0].as_py() == 1
        finally:
            execute_dml(cur, f"DROP TABLE IF EXISTS {table_name}")
            cur.close()
            conn.close()

    def test_multiple_ddl_in_sequence(self):
        """Multiple DDL statements in sequence should all succeed."""
        prefix = f"eu_multi_{uuid4().hex[:8]}"
        conn = create_connection()
        cur = conn.cursor()
        tables = [f"{prefix}_t{i}" for i in range(5)]
        try:
            for t in tables:
                execute_dml(cur, f"CREATE TABLE {t} (id INTEGER, val VARCHAR)")
            for t in tables:
                execute_dml(cur, f"DROP TABLE {t}")
            # Server should still be alive
            cur.execute("SELECT 1 AS alive")
            assert cur.fetch_arrow_table().column("alive")[0].as_py() == 1
        finally:
            for t in tables:
                try:
                    execute_dml(cur, f"DROP TABLE IF EXISTS {t}")
                except Exception:
                    pass
            cur.close()
            conn.close()

    def test_update_zero_rows(self):
        """UPDATE matching zero rows should return 0, not crash."""
        table_name = f"eu_zero_{uuid4().hex[:8]}"
        conn = create_connection()
        cur = conn.cursor()
        try:
            execute_dml(cur, f"CREATE TABLE {table_name} (id INTEGER)")
            # UPDATE with no matching rows
            execute_dml(
                cur, f"UPDATE {table_name} SET id = 999 WHERE id = -1"
            )
            # Server still alive
            cur.execute("SELECT 1 AS alive")
            assert cur.fetch_arrow_table().column("alive")[0].as_py() == 1
        finally:
            execute_dml(cur, f"DROP TABLE IF EXISTS {table_name}")
            cur.close()
            conn.close()

    def test_delete_zero_rows(self):
        """DELETE matching zero rows should succeed without crash."""
        table_name = f"eu_delz_{uuid4().hex[:8]}"
        conn = create_connection()
        cur = conn.cursor()
        try:
            execute_dml(cur, f"CREATE TABLE {table_name} (id INTEGER)")
            execute_dml(cur, f"DELETE FROM {table_name} WHERE id = -1")
            cur.execute("SELECT 1 AS alive")
            assert cur.fetch_arrow_table().column("alive")[0].as_py() == 1
        finally:
            execute_dml(cur, f"DROP TABLE IF EXISTS {table_name}")
            cur.close()
            conn.close()


class TestBindParametersClear:
    """C04: bind_parameters must be cleared between prepared statement executions."""

    def test_prepared_statement_reuse_with_different_param_count(self):
        """Re-executing a prepared statement should use only the latest parameters."""
        conn = create_connection()
        cur = conn.cursor()
        try:
            # First execution with parameter
            cur.execute(
                "SELECT * FROM nation WHERE n_nationkey = ?", parameters=[1]
            )
            t1 = cur.fetch_arrow_table()
            assert t1.num_rows == 1
            assert t1.column("n_nationkey")[0].as_py() == 1

            # Second execution with different parameter on SAME cursor
            cur.execute(
                "SELECT * FROM nation WHERE n_nationkey = ?", parameters=[5]
            )
            t2 = cur.fetch_arrow_table()
            assert t2.num_rows == 1
            assert t2.column("n_nationkey")[0].as_py() == 5
        finally:
            cur.close()
            conn.close()

    def test_prepared_insert_reuse(self):
        """Repeated INSERT via prepared statement should not accumulate params."""
        table_name = f"bp_reuse_{uuid4().hex[:8]}"
        conn = create_connection()
        cur = conn.cursor()
        try:
            execute_dml(cur, f"CREATE TABLE {table_name} (id INTEGER, val VARCHAR)")

            # Insert 3 rows via same cursor
            for i in range(3):
                execute_dml(
                    cur,
                    f"INSERT INTO {table_name} VALUES (?, ?)",
                    parameters=[i, f"row_{i}"],
                )

            # Verify exact row count (should be 3, not more from accumulated params)
            cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
            count = cur.fetch_arrow_table().column("cnt")[0].as_py()
            assert count == 3, (
                f"Expected 3 rows but got {count}; "
                f"bind_parameters may be accumulating across executions"
            )

            # Verify data correctness
            cur.execute(f"SELECT id, val FROM {table_name} ORDER BY id")
            table = cur.fetch_arrow_table()
            ids = table.column("id").to_pylist()
            vals = table.column("val").to_pylist()
            assert ids == [0, 1, 2]
            assert vals == ["row_0", "row_1", "row_2"]
        finally:
            execute_dml(cur, f"DROP TABLE IF EXISTS {table_name}")
            cur.close()
            conn.close()
