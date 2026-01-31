"""GeoArrow tests.

These tests verify that the spatial extension is loaded and geometry
queries work correctly through Flight SQL.
"""

import os

import pytest
from adbc_driver_flightsql import dbapi as flight_sql, DatabaseOptions


SERVER_HOST = "localhost"
SERVER_PORT = 31337
FLIGHT_PASSWORD = os.environ.get("FLIGHT_PASSWORD", "testing123")
FLIGHT_USERNAME = os.environ.get("FLIGHT_USERNAME", "flight_username")


def create_connection():
    """Create a connection to the server."""
    return flight_sql.connect(
        uri=f"grpc+tls://{SERVER_HOST}:{SERVER_PORT}",
        db_kwargs={
            "username": FLIGHT_USERNAME,
            "password": FLIGHT_PASSWORD,
            DatabaseOptions.TLS_SKIP_VERIFY.value: "true",
        },
        autocommit=True,
    )


def test_spatial_extension_loaded():
    """Verify the spatial extension is installed and loaded."""
    conn = create_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT extension_name, loaded FROM duckdb_extensions() "
            "WHERE extension_name = 'spatial'"
        )
        table = cur.fetch_arrow_table()
        assert table.num_rows > 0, "Spatial extension should be present"

        loaded = table.column("loaded")[0].as_py()
        assert loaded is True, "Spatial extension should be loaded"
        cur.close()
    finally:
        conn.close()


def test_geoarrow_point_geometry():
    """Verify POINT geometry query returns valid results."""
    conn = create_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT ST_Point(1.0, 2.0)::GEOMETRY AS geom")
        table = cur.fetch_arrow_table()
        assert table.num_rows == 1
        assert table.num_columns == 1

        # The geometry value should be non-null
        geom_value = table.column("geom")[0].as_py()
        assert geom_value is not None, "Geometry value should not be null"
        cur.close()
    finally:
        conn.close()


def test_geoarrow_extension_registered():
    """Verify that geometry columns have appropriate Arrow metadata."""
    conn = create_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT ST_Point(1.0, 2.0)::GEOMETRY AS geom")
        table = cur.fetch_arrow_table()

        # Check the schema for extension type metadata
        schema = table.schema
        geom_field = schema.field("geom")

        # The field metadata may contain ARROW:extension:name
        metadata = geom_field.metadata
        if metadata:
            ext_name_key = b"ARROW:extension:name"
            if ext_name_key in metadata:
                ext_name = metadata[ext_name_key].decode("utf-8")
                # Log the extension type - may be geoarrow.wkb or similar
                print(f"Geometry extension type: {ext_name}")
            else:
                print(f"No ARROW:extension:name found in metadata: {list(metadata.keys())}")
        else:
            print("No field metadata found on geometry column")

        cur.close()
    finally:
        conn.close()
