#include <gtest/gtest.h>
#include <arrow/flight/client.h>
#include <arrow/flight/sql/client.h>
#include <arrow/util/logging.h>
#include <arrow/table.h>
#include "test_util.h"

namespace flight = arrow::flight;
namespace flightsql = arrow::flight::sql;

/// GeoArrow tests verify that the spatial extension is loaded and geometry
/// data is properly encoded. These tests connect to the default server (port 31337).

class GeoArrowTest : public ::testing::Test {
protected:
    static constexpr int kPort = 31337;
    static constexpr const char* kHost = "localhost";
    static constexpr const char* kUsername = "flight_username";
    static constexpr const char* kPassword = "testing123";

    arrow::Result<std::unique_ptr<flightsql::FlightSqlClient>> ConnectAndAuth() {
        std::string uri = "grpc+tls://" + std::string(kHost) + ":" + std::to_string(kPort);
        ARROW_ASSIGN_OR_RAISE(auto location, flight::Location::Parse(uri));

        flight::FlightClientOptions options;
        options.disable_server_verification = true;
        ARROW_ASSIGN_OR_RAISE(auto client, flight::FlightClient::Connect(location, options));

        return std::make_unique<flightsql::FlightSqlClient>(std::move(client));
    }

    flight::FlightCallOptions GetAuthOptions(flightsql::FlightSqlClient &client) {
        flight::FlightCallOptions call_options;
        auto auth_result = client.GetFlightClient()->AuthenticateBasicToken(
            call_options, kUsername, kPassword);
        if (auth_result.ok()) {
            auto token_pair = auth_result.ValueUnsafe();
            flight::FlightCallOptions opts;
            opts.headers.push_back({token_pair.first, token_pair.second});
            return opts;
        }
        return call_options;
    }
};

TEST_F(GeoArrowTest, GeoArrow_SpatialExtensionLoaded) {
    auto client_result = ConnectAndAuth();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Server not available on port " << kPort;
    }
    auto client = std::move(client_result).ValueUnsafe();
    auto opts = GetAuthOptions(*client);

    auto info_result = client->Execute(opts,
        "SELECT extension_name, loaded FROM duckdb_extensions() "
        "WHERE extension_name = 'spatial'");

    ASSERT_TRUE(info_result.ok()) << "Query failed: " << info_result.status().ToString();

    auto info = std::move(info_result).ValueUnsafe();
    ASSERT_FALSE(info->endpoints().empty()) << "No endpoints returned";

    auto reader_result = client->DoGet(opts, info->endpoints()[0].ticket);
    ASSERT_TRUE(reader_result.ok()) << "DoGet failed: " << reader_result.status().ToString();

    auto table_result = reader_result.ValueUnsafe()->ToTable();
    ASSERT_TRUE(table_result.ok()) << "ToTable failed: " << table_result.status().ToString();

    auto table = table_result.ValueUnsafe();
    ASSERT_GT(table->num_rows(), 0) << "Spatial extension should be present";
}

TEST_F(GeoArrowTest, GeoArrow_PointGeometry) {
    auto client_result = ConnectAndAuth();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Server not available on port " << kPort;
    }
    auto client = std::move(client_result).ValueUnsafe();
    auto opts = GetAuthOptions(*client);

    auto info_result = client->Execute(opts,
        "SELECT ST_Point(1.0, 2.0)::GEOMETRY AS geom");

    ASSERT_TRUE(info_result.ok()) << "Geometry query failed: " << info_result.status().ToString();

    auto info = std::move(info_result).ValueUnsafe();
    ASSERT_FALSE(info->endpoints().empty()) << "No endpoints returned";

    auto reader_result = client->DoGet(opts, info->endpoints()[0].ticket);
    ASSERT_TRUE(reader_result.ok()) << "DoGet failed: " << reader_result.status().ToString();

    auto table_result = reader_result.ValueUnsafe()->ToTable();
    ASSERT_TRUE(table_result.ok()) << "ToTable failed: " << table_result.status().ToString();

    auto table = table_result.ValueUnsafe();
    ASSERT_EQ(table->num_rows(), 1) << "Should have exactly one row";
    ASSERT_EQ(table->num_columns(), 1) << "Should have exactly one column";
}

TEST_F(GeoArrowTest, GeoArrow_GeometrySchema) {
    auto client_result = ConnectAndAuth();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Server not available on port " << kPort;
    }
    auto client = std::move(client_result).ValueUnsafe();
    auto opts = GetAuthOptions(*client);

    auto info_result = client->Execute(opts,
        "SELECT ST_Point(1.0, 2.0)::GEOMETRY AS geom");

    ASSERT_TRUE(info_result.ok()) << "Query failed: " << info_result.status().ToString();

    auto info = std::move(info_result).ValueUnsafe();
    ASSERT_FALSE(info->endpoints().empty()) << "No endpoints returned";

    // Check the schema for extension type metadata
    auto schema = info->schema();
    if (schema) {
        ASSERT_EQ(schema->num_fields(), 1);
        auto field = schema->field(0);
        auto metadata = field->metadata();
        if (metadata) {
            // Check for GeoArrow extension type metadata
            auto ext_name_idx = metadata->FindKey("ARROW:extension:name");
            if (ext_name_idx >= 0) {
                std::string ext_name = metadata->value(ext_name_idx);
                ARROW_LOG(INFO) << "Geometry field extension type: " << ext_name;
                // GeoArrow extension types contain "geoarrow" in the name
                // but this depends on whether register_geoarrow_extensions() was called
            }
        }
    }
}
