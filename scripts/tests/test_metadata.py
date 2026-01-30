"""Metadata API tests — verify GetTables, GetSchemas, SQL injection protection."""

import pytest


def test_get_tables(conn):
    """adbc_get_objects lists tables."""
    objects = conn.adbc_get_objects(depth="tables").read_all()
    assert objects.num_rows > 0


def test_get_table_types(conn):
    """adbc_get_table_types returns types."""
    table_types = conn.adbc_get_table_types()
    # adbc_get_table_types() returns a list, not an ArrowTable
    assert len(table_types) > 0


def test_get_sql_info(conn):
    """adbc_get_info returns server info."""
    info = conn.adbc_get_info()
    # adbc_get_info() returns a dict, not an ArrowTable
    assert len(info) > 0


@pytest.mark.parametrize(
    "malicious_input",
    [
        "'; DROP TABLE nation; --",
        "' OR '1'='1",
        "'; INSERT INTO nation VALUES(99,'HACK',99,'x'); --",
        "\\'; DROP TABLE nation; --",
    ],
)
def test_sql_injection_preserves_data(conn, malicious_input):
    """Malicious metadata filter must not cause SQL injection."""
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) AS cnt FROM nation")
    count_before = cur.fetch_arrow_table().column("cnt")[0].as_py()

    try:
        conn.adbc_get_objects(
            depth="tables", table_name_filter=malicious_input
        ).read_all()
    except Exception:
        pass  # Expected — key is that data is not corrupted

    cur.execute("SELECT COUNT(*) AS cnt FROM nation")
    count_after = cur.fetch_arrow_table().column("cnt")[0].as_py()
    assert count_after == count_before == 25
    cur.close()
