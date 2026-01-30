"""Transaction tests — uses ADBC DBAPI transaction API."""

import pytest
from uuid import uuid4
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from conftest import create_connection, execute_dml


def test_commit_persists_data(conn):
    """autocommit=False -> INSERT -> commit() -> data visible."""
    table_name = f"txn_commit_{uuid4().hex[:8]}"
    cur = conn.cursor()
    try:
        execute_dml(cur, f"CREATE TABLE {table_name} (id INTEGER, val VARCHAR)")

        # Use a separate connection with autocommit=False for the transaction
        txn_conn = create_connection(autocommit=False)
        txn_cur = txn_conn.cursor()
        try:
            execute_dml(txn_cur, f"INSERT INTO {table_name} VALUES (1, 'committed')")
            txn_conn.commit()
        finally:
            txn_cur.close()
            txn_conn.close()

        cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
        assert cur.fetch_arrow_table().column("cnt")[0].as_py() == 1
    finally:
        execute_dml(cur, f"DROP TABLE IF EXISTS {table_name}")
        cur.close()


def test_rollback_discards_data(conn):
    """autocommit=False -> INSERT -> rollback() -> data not visible."""
    table_name = f"txn_rollback_{uuid4().hex[:8]}"
    cur = conn.cursor()
    try:
        execute_dml(cur, f"CREATE TABLE {table_name} (id INTEGER)")

        txn_conn = create_connection(autocommit=False)
        txn_cur = txn_conn.cursor()
        try:
            execute_dml(txn_cur, f"INSERT INTO {table_name} VALUES (1)")
            txn_conn.rollback()
        finally:
            txn_cur.close()
            txn_conn.close()

        cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
        assert cur.fetch_arrow_table().column("cnt")[0].as_py() == 0
    finally:
        execute_dml(cur, f"DROP TABLE IF EXISTS {table_name}")
        cur.close()


def test_autocommit_dml(conn):
    """autocommit=True -> INSERT auto-persists."""
    table_name = f"txn_auto_{uuid4().hex[:8]}"
    cur = conn.cursor()
    try:
        execute_dml(cur, f"CREATE TABLE {table_name} (id INTEGER)")
        execute_dml(cur, f"INSERT INTO {table_name} VALUES (1)")

        # Verify with a new connection
        conn2 = create_connection()
        cur2 = conn2.cursor()
        cur2.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
        assert cur2.fetch_arrow_table().column("cnt")[0].as_py() == 1
        cur2.close()
        conn2.close()
    finally:
        execute_dml(cur, f"DROP TABLE IF EXISTS {table_name}")
        cur.close()


def test_transaction_internal_visibility():
    """INSERT visible within the same transaction."""
    table_name = f"txn_internal_{uuid4().hex[:8]}"
    # Setup with autocommit connection
    setup_conn = create_connection(autocommit=True)
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER)")
    try:
        txn_conn = create_connection(autocommit=False)
        txn_cur = txn_conn.cursor()
        try:
            execute_dml(txn_cur, f"INSERT INTO {table_name} VALUES (1)")
            txn_cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
            assert txn_cur.fetch_arrow_table().column("cnt")[0].as_py() == 1
            txn_conn.commit()
        finally:
            txn_cur.close()
            txn_conn.close()
    finally:
        execute_dml(setup_cur, f"DROP TABLE IF EXISTS {table_name}")
        setup_cur.close()
        setup_conn.close()


def test_transaction_update(conn):
    """UPDATE within transaction, committed."""
    table_name = f"txn_upd_{uuid4().hex[:8]}"
    cur = conn.cursor()
    try:
        execute_dml(cur, f"CREATE TABLE {table_name} (id INTEGER, val VARCHAR)")
        execute_dml(cur, f"INSERT INTO {table_name} VALUES (1, 'old')")

        txn_conn = create_connection(autocommit=False)
        txn_cur = txn_conn.cursor()
        try:
            execute_dml(txn_cur, f"UPDATE {table_name} SET val = 'new' WHERE id = 1")
            txn_conn.commit()
        finally:
            txn_cur.close()
            txn_conn.close()

        cur.execute(f"SELECT val FROM {table_name} WHERE id = 1")
        assert cur.fetch_arrow_table().column("val")[0].as_py() == "new"
    finally:
        execute_dml(cur, f"DROP TABLE IF EXISTS {table_name}")
        cur.close()


def test_transaction_delete(conn):
    """DELETE within transaction, committed."""
    table_name = f"txn_del_{uuid4().hex[:8]}"
    cur = conn.cursor()
    try:
        execute_dml(cur, f"CREATE TABLE {table_name} (id INTEGER)")
        execute_dml(cur, f"INSERT INTO {table_name} VALUES (1)")

        txn_conn = create_connection(autocommit=False)
        txn_cur = txn_conn.cursor()
        try:
            execute_dml(txn_cur, f"DELETE FROM {table_name} WHERE id = 1")
            txn_conn.commit()
        finally:
            txn_cur.close()
            txn_conn.close()

        cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
        assert cur.fetch_arrow_table().column("cnt")[0].as_py() == 0
    finally:
        execute_dml(cur, f"DROP TABLE IF EXISTS {table_name}")
        cur.close()


def test_transaction_ddl():
    """DDL (CREATE TABLE) within transaction."""
    table_name = f"txn_ddl_{uuid4().hex[:8]}"
    txn_conn = create_connection(autocommit=False)
    txn_cur = txn_conn.cursor()
    try:
        execute_dml(txn_cur, f"CREATE TABLE {table_name} (id INTEGER)")
        txn_conn.commit()
    finally:
        txn_cur.close()
        txn_conn.close()

    # Verify with autocommit connection
    verify_conn = create_connection(autocommit=True)
    verify_cur = verify_conn.cursor()
    try:
        verify_cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
        assert verify_cur.fetch_arrow_table().column("cnt")[0].as_py() == 0
    finally:
        execute_dml(verify_cur, f"DROP TABLE IF EXISTS {table_name}")
        verify_cur.close()
        verify_conn.close()


def test_error_invalidates_transaction():
    """DuckDB: statement failure within transaction invalidates it; must rollback."""
    table_name = f"txn_err_{uuid4().hex[:8]}"
    setup_conn = create_connection(autocommit=True)
    setup_cur = setup_conn.cursor()
    execute_dml(setup_cur, f"CREATE TABLE {table_name} (id INTEGER PRIMARY KEY)")
    try:
        txn_conn = create_connection(autocommit=False)
        txn_cur = txn_conn.cursor()
        try:
            execute_dml(txn_cur, f"INSERT INTO {table_name} VALUES (1)")
            # Trigger constraint violation — duplicate primary key
            with pytest.raises(Exception):
                execute_dml(txn_cur, f"INSERT INTO {table_name} VALUES (1)")

            # Transaction is now invalid — must rollback
            txn_conn.rollback()
        finally:
            txn_cur.close()
            txn_conn.close()

        # Verify the first INSERT was also rolled back
        setup_cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
        assert setup_cur.fetch_arrow_table().column("cnt")[0].as_py() == 0
    finally:
        execute_dml(setup_cur, f"DROP TABLE IF EXISTS {table_name}")
        setup_cur.close()
        setup_conn.close()


def test_large_transaction(conn):
    """Transaction with 1000+ rows."""
    table_name = f"txn_large_{uuid4().hex[:8]}"
    cur = conn.cursor()
    try:
        execute_dml(cur, f"CREATE TABLE {table_name} (id INTEGER)")

        txn_conn = create_connection(autocommit=False)
        txn_cur = txn_conn.cursor()
        try:
            for i in range(1000):
                execute_dml(txn_cur, f"INSERT INTO {table_name} VALUES ({i})")
            txn_conn.commit()
        finally:
            txn_cur.close()
            txn_conn.close()

        cur.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}")
        assert cur.fetch_arrow_table().column("cnt")[0].as_py() == 1000
    finally:
        execute_dml(cur, f"DROP TABLE IF EXISTS {table_name}")
        cur.close()
