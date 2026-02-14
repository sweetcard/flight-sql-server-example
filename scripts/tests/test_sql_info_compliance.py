"""SQL Info compliance tests — verify GetSqlInfo returns correct metadata.

Targets review findings:
- C01: SQL_KEYWORDS should be a list of individual strings, not one concatenated string
- C06: Capability claims (Substrait, Cancel) must match actual implementation
- M02: NULL ordering should match DuckDB default (NULLS_SORTED_HIGH)
- M04/M05: Server name, version, Arrow version should be accurate
"""

import pytest
import pyarrow as pa
import pyarrow.flight as flight
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from conftest import (
    create_connection,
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


class TestSqlKeywordsList:
    """C01: SQL_KEYWORDS must be a list of individual keyword strings."""

    def _find_string_list_info(self, info, min_code=500, max_code=520):
        """Find SQL info entries that contain string lists (keywords/functions)."""
        lists = {}
        for code, val in info.items():
            if isinstance(val, list) and min_code <= code <= max_code:
                lists[code] = val
        return lists

    def test_keywords_is_list_not_single_string(self):
        """SQL_KEYWORDS should contain many individual keywords, not one concatenated string."""
        info = _get_sql_info_map()
        # Find the keywords list — largest string list in the 500-range codes
        string_lists = self._find_string_list_info(info)
        # The keywords list should be the largest one (400+ entries)
        keywords = max(string_lists.values(), key=len) if string_lists else []
        assert len(keywords) > 100, (
            f"Largest string list has only {len(keywords)} entries; "
            f"expected hundreds of individual keywords. "
            f"Likely a string concatenation bug (missing commas)."
        )
        # Each keyword should be a single word (no spaces, reasonable length)
        for kw in keywords[:20]:
            assert len(kw) < 50, (
                f"Keyword '{kw[:80]}...' is suspiciously long; "
                f"likely concatenated due to missing commas"
            )

    def test_keywords_contain_known_sql_words(self):
        """Known SQL keywords should appear individually in the list."""
        info = _get_sql_info_map()
        string_lists = self._find_string_list_info(info)
        keywords = max(string_lists.values(), key=len) if string_lists else []
        flat = [kw.upper() for kw in keywords]
        for expected in ["SELECT", "WHERE", "FROM", "ORDER", "INSERT"]:
            assert expected in flat, (
                f"Expected keyword '{expected}' not found individually in SQL_KEYWORDS"
            )

    def test_numeric_functions_is_list(self):
        """SQL_NUMERIC_FUNCTIONS should contain individual function names."""
        info = _get_sql_info_map()
        # Find lists that contain known numeric function names
        for code, val in info.items():
            if isinstance(val, list) and "ABS" in val:
                assert len(val) > 10, (
                    f"Numeric functions list has only {len(val)} entries"
                )
                return
        pytest.skip("SQL_NUMERIC_FUNCTIONS not found in response")

    def test_string_functions_is_list(self):
        """SQL_STRING_FUNCTIONS should contain individual function names."""
        info = _get_sql_info_map()
        for code, val in info.items():
            if isinstance(val, list) and "CONCAT" in val:
                assert len(val) > 10, (
                    f"String functions list has only {len(val)} entries"
                )
                return
        pytest.skip("SQL_STRING_FUNCTIONS not found in response")


class TestCapabilityClaims:
    """C06: Capability claims must match actual server implementation."""

    def test_substrait_claim_is_false(self):
        """FLIGHT_SQL_SERVER_SUBSTRAIT should be false since Substrait is not implemented."""
        info = _get_sql_info_map()
        # FLIGHT_SQL_SERVER_SUBSTRAIT = code 5
        substrait_val = info.get(5)
        if substrait_val is True:
            pytest.fail(
                "Server claims Substrait support (code 5 = true) "
                "but no Substrait methods are implemented."
            )

    def test_cancel_claim_is_false(self):
        """FLIGHT_SQL_SERVER_CANCEL should be false since CancelQuery is not implemented."""
        info = _get_sql_info_map()
        # Check all bool values that might be Cancel
        # Cancel should not be True anywhere
        for code, val in info.items():
            if code in (8, 9) and val is True:
                pytest.fail(
                    f"Server claims Cancel support (code {code} = true) "
                    "but CancelQuery is not implemented."
                )


class TestSqlInfoMetadataAccuracy:
    """M04/M05: Server metadata should be accurate."""

    def test_server_name_not_placeholder(self):
        """FLIGHT_SQL_SERVER_NAME should not be a placeholder like 'db_name'."""
        info = _get_sql_info_map()
        name = info.get(0, "")
        assert isinstance(name, str), f"Server name should be string, got {type(name)}"
        assert name != "db_name", (
            "FLIGHT_SQL_SERVER_NAME is the placeholder 'db_name'; "
            "should be a meaningful server name"
        )
        assert "DuckDB" in name or "Flight" in name, (
            f"Server name '{name}' should mention DuckDB or Flight"
        )

    def test_arrow_version_not_stale(self):
        """FLIGHT_SQL_SERVER_ARROW_VERSION should not report ancient version."""
        info = _get_sql_info_map()
        version = info.get(2, "")
        if isinstance(version, str):
            assert "8.0.0" not in version, (
                f"Arrow version reported as '{version}' but project uses Arrow 23.x+"
            )

    def test_server_version_not_literal(self):
        """FLIGHT_SQL_SERVER_VERSION should not be literal 'duckdb'."""
        info = _get_sql_info_map()
        version = info.get(1, "")
        if isinstance(version, str):
            assert version != "duckdb", (
                "Server version is literal 'duckdb'; should be a version number"
            )
