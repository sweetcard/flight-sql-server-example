"""Snapshot isolation tests — DuckDB uses snapshot isolation, not read committed."""

import pytest
from uuid import uuid4
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from conftest import create_connection, execute_dml


def test_uncommitted_invisible():
    """A's uncommitted data is not visible to B (autocommit mode)."""
    table_name = f"snap_uncommit_{uuid4().hex[:8]}"
    setup_conn = create_connection(autocommit=True)
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER)")
    try:
        # A starts a transaction and inserts (but does NOT commit)
        conn_a = create_connection(autocommit=False)
        cur_a = conn_a.cursor()
        execute_dml(cur_a, f"INSERT INTO {table_name} VALUES (1)")

        # B in autocommit — should not see A's uncommitted data
        conn_b = create_connection(autocommit=True)
        cur_b = conn_b.cursor()
        cur_b.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
        assert cur_b.fetch_arrow_table().column("cnt")[0].as_py() == 0

        conn_a.rollback()
        cur_a.close()
        conn_a.close()
        cur_b.close()
        conn_b.close()
    finally:
        execute_dml(setup_cur, f"DROP TABLE IF EXISTS {table_name}")
        setup_cur.close()
        setup_conn.close()


def test_committed_visible_in_autocommit():
    """After A commits, B (autocommit) can see the data."""
    table_name = f"snap_commit_{uuid4().hex[:8]}"
    setup_conn = create_connection(autocommit=True)
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER)")
    try:
        # A inserts and commits in a transaction
        conn_a = create_connection(autocommit=False)
        cur_a = conn_a.cursor()
        execute_dml(cur_a, f"INSERT INTO {table_name} VALUES (1)")
        conn_a.commit()
        cur_a.close()
        conn_a.close()

        # B in autocommit — should see committed data
        conn_b = create_connection(autocommit=True)
        cur_b = conn_b.cursor()
        cur_b.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
        assert cur_b.fetch_arrow_table().column("cnt")[0].as_py() == 1
        cur_b.close()
        conn_b.close()
    finally:
        execute_dml(setup_cur, f"DROP TABLE IF EXISTS {table_name}")
        setup_cur.close()
        setup_conn.close()


def test_snapshot_frozen_after_begin():
    """Active transaction sees frozen snapshot — can't see other connection's commits."""
    table_name = f"snap_frozen_{uuid4().hex[:8]}"
    setup_conn = create_connection(autocommit=True)
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER)")
    try:
        # B starts a transaction (gets snapshot)
        conn_b = create_connection(autocommit=False)
        cur_b = conn_b.cursor()
        cur_b.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
        assert cur_b.fetch_arrow_table().column("cnt")[0].as_py() == 0

        # A inserts and commits during B's transaction
        conn_a = create_connection(autocommit=True)
        cur_a = conn_a.cursor()
        execute_dml(cur_a, f"INSERT INTO {table_name} VALUES (1)")
        cur_a.close()
        conn_a.close()

        # B's snapshot is frozen — should NOT see A's commit
        cur_b.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
        assert cur_b.fetch_arrow_table().column("cnt")[0].as_py() == 0  # Still 0!

        # B commits its transaction
        conn_b.commit()

        # B in autocommit now sees the data
        cur_b2 = conn_b.cursor()
        # Need a new connection in autocommit mode to get fresh snapshot
        conn_b2 = create_connection(autocommit=True)
        cur_b2 = conn_b2.cursor()
        cur_b2.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
        assert cur_b2.fetch_arrow_table().column("cnt")[0].as_py() == 1
        cur_b2.close()
        conn_b2.close()

        cur_b.close()
        conn_b.close()
    finally:
        execute_dml(setup_cur, f"DROP TABLE IF EXISTS {table_name}")
        setup_cur.close()
        setup_conn.close()


def test_phantom_visible_in_autocommit():
    """In autocommit mode, each query gets a fresh snapshot and sees new commits."""
    table_name = f"snap_phantom_{uuid4().hex[:8]}"
    setup_conn = create_connection(autocommit=True)
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER)")
    try:
        # A queries in autocommit — sees 0 rows
        conn_a = create_connection(autocommit=True)
        cur_a = conn_a.cursor()
        cur_a.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
        assert cur_a.fetch_arrow_table().column("cnt")[0].as_py() == 0

        # B inserts and commits
        conn_b = create_connection(autocommit=True)
        cur_b = conn_b.cursor()
        execute_dml(cur_b, f"INSERT INTO {table_name} VALUES (1)")
        cur_b.close()
        conn_b.close()

        # A queries again in autocommit — sees the new row (phantom read)
        cur_a.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
        assert cur_a.fetch_arrow_table().column("cnt")[0].as_py() == 1
        cur_a.close()
        conn_a.close()
    finally:
        execute_dml(setup_cur, f"DROP TABLE IF EXISTS {table_name}")
        setup_cur.close()
        setup_conn.close()


def test_write_conflict_detection():
    """Two transactions UPDATE same row — second executor gets immediate error."""
    table_name = f"snap_conflict_{uuid4().hex[:8]}"
    setup_conn = create_connection(autocommit=True)
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER PRIMARY KEY, val VARCHAR)")
    execute_dml(setup_cur, f"INSERT INTO {table_name} VALUES (1, 'original')")
    try:
        conn_a = create_connection(autocommit=False)
        conn_b = create_connection(autocommit=False)
        cur_a = conn_a.cursor()
        cur_b = conn_b.cursor()

        # A updates the row first
        execute_dml(cur_a, f"UPDATE {table_name} SET val = 'from_a' WHERE id = 1")

        # B tries to update the same row — should get conflict error
        with pytest.raises(Exception):
            execute_dml(cur_b, f"UPDATE {table_name} SET val = 'from_b' WHERE id = 1")

        conn_a.commit()
        conn_b.rollback()

        cur_a.close()
        conn_a.close()
        cur_b.close()
        conn_b.close()

        # Verify A's update won
        setup_cur.execute(f"SELECT val FROM {table_name} WHERE id = 1")
        assert setup_cur.fetch_arrow_table().column("val")[0].as_py() == "from_a"
    finally:
        execute_dml(setup_cur, f"DROP TABLE IF EXISTS {table_name}")
        setup_cur.close()
        setup_conn.close()


def test_concurrent_independent_tables():
    """A and B INSERT into different tables — both succeed."""
    table_a = f"snap_indep_a_{uuid4().hex[:8]}"
    table_b = f"snap_indep_b_{uuid4().hex[:8]}"
    setup_conn = create_connection(autocommit=True)
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_a} (id INTEGER)")
    execute_dml(setup_cur, f"CREATE TABLE {table_b} (id INTEGER)")
    try:
        conn_a = create_connection(autocommit=False)
        conn_b = create_connection(autocommit=False)
        cur_a = conn_a.cursor()
        cur_b = conn_b.cursor()

        execute_dml(cur_a, f"INSERT INTO {table_a} VALUES (1)")
        execute_dml(cur_b, f"INSERT INTO {table_b} VALUES (2)")

        conn_a.commit()
        conn_b.commit()

        cur_a.close()
        conn_a.close()
        cur_b.close()
        conn_b.close()

        # Verify with autocommit connection
        setup_cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_a}")
        assert setup_cur.fetch_arrow_table().column("cnt")[0].as_py() == 1
        setup_cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_b}")
        assert setup_cur.fetch_arrow_table().column("cnt")[0].as_py() == 1
    finally:
        execute_dml(setup_cur, f"DROP TABLE IF EXISTS {table_a}")
        execute_dml(setup_cur, f"DROP TABLE IF EXISTS {table_b}")
        setup_cur.close()
        setup_conn.close()


def test_concurrent_append_same_table():
    """A and B both INSERT into the same table (no unique constraint) — both succeed."""
    table_name = f"snap_append_{uuid4().hex[:8]}"
    setup_conn = create_connection(autocommit=True)
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER)")
    try:
        conn_a = create_connection(autocommit=False)
        conn_b = create_connection(autocommit=False)
        cur_a = conn_a.cursor()
        cur_b = conn_b.cursor()

        execute_dml(cur_a, f"INSERT INTO {table_name} VALUES (1)")
        execute_dml(cur_b, f"INSERT INTO {table_name} VALUES (2)")

        conn_a.commit()
        conn_b.commit()

        cur_a.close()
        conn_a.close()
        cur_b.close()
        conn_b.close()

        setup_cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
        assert setup_cur.fetch_arrow_table().column("cnt")[0].as_py() == 2
    finally:
        execute_dml(setup_cur, f"DROP TABLE IF EXISTS {table_name}")
        setup_cur.close()
        setup_conn.close()


def test_rollback_invisible():
    """After A rolls back, B sees no data."""
    table_name = f"snap_rb_{uuid4().hex[:8]}"
    setup_conn = create_connection(autocommit=True)
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER)")
    try:
        conn_a = create_connection(autocommit=False)
        cur_a = conn_a.cursor()
        execute_dml(cur_a, f"INSERT INTO {table_name} VALUES (1)")
        conn_a.rollback()
        cur_a.close()
        conn_a.close()

        conn_b = create_connection(autocommit=True)
        cur_b = conn_b.cursor()
        cur_b.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
        assert cur_b.fetch_arrow_table().column("cnt")[0].as_py() == 0
        cur_b.close()
        conn_b.close()
    finally:
        execute_dml(setup_cur, f"DROP TABLE IF EXISTS {table_name}")
        setup_cur.close()
        setup_conn.close()


def test_connection_isolation():
    """Different connections do not share state (e.g. temp tables)."""
    conn_a = create_connection()
    conn_b = create_connection()
    cur_a = conn_a.cursor()
    cur_b = conn_b.cursor()
    try:
        # Create a temp table in A — should not be visible in B
        execute_dml(cur_a, "CREATE TEMP TABLE temp_iso_test (id INTEGER)")
        with pytest.raises(Exception):
            cur_b.execute("SELECT * FROM temp_iso_test")
            cur_b.fetch_arrow_table()
    finally:
        cur_a.close()
        cur_b.close()
        conn_a.close()
        conn_b.close()
