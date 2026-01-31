#include <gtest/gtest.h>
#include <arrow/flight/client.h>
#include <arrow/flight/sql/client.h>
#include <arrow/util/logging.h>
#include "test_util.h"

namespace flight = arrow::flight;
namespace flightsql = arrow::flight::sql;

/// Read-only mode tests connect to a server started with --readonly flag.
/// These tests require a separate server instance on a different port.
/// When running as part of the full test suite, the test runner script
/// should start a readonly server instance on port 31370.

class ReadOnlyTest : public ::testing::Test {
protected:
    static constexpr int kPort = 31370;
    static constexpr const char* kHost = "localhost";
    static constexpr const char* kUsername = "flight_username";
    static constexpr const char* kPassword = "testing123";

    arrow::Result<std::unique_ptr<flightsql::FlightSqlClient>> ConnectAndAuth() {
        std::string uri = "grpc+tls://" + std::string(kHost) + ":" + std::to_string(kPort);
        ARROW_ASSIGN_OR_RAISE(auto location, flight::Location::Parse(uri));

        flight::FlightClientOptions options;
        options.disable_server_verification = true;
        ARROW_ASSIGN_OR_RAISE(auto client, flight::FlightClient::Connect(location, options));

        auto sql_client = std::make_unique<flightsql::FlightSqlClient>(std::move(client));

        // Authenticate
        flight::FlightCallOptions call_options;
        ARROW_ASSIGN_OR_RAISE(auto token_pair,
            sql_client->GetFlightClient()->AuthenticateBasicToken(call_options, kUsername, kPassword));

        return sql_client;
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

TEST_F(ReadOnlyTest, ReadOnly_SelectAllowed) {
    auto client_result = ConnectAndAuth();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Read-only server not available on port " << kPort;
    }
    auto client = std::move(client_result).ValueUnsafe();
    auto opts = GetAuthOptions(*client);

    auto info_result = client->Execute(opts, "SELECT 1 AS num");
    ASSERT_TRUE(info_result.ok()) << "SELECT should work in read-only mode: "
                                   << info_result.status().ToString();
}

TEST_F(ReadOnlyTest, ReadOnly_InsertDenied) {
    auto client_result = ConnectAndAuth();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Read-only server not available on port " << kPort;
    }
    auto client = std::move(client_result).ValueUnsafe();
    auto opts = GetAuthOptions(*client);

    auto result = client->ExecuteUpdate(opts, "INSERT INTO region VALUES (99, 'TEST', 'test comment')");
    ASSERT_FALSE(result.ok()) << "INSERT should be denied in read-only mode";
}

TEST_F(ReadOnlyTest, ReadOnly_CreateTableDenied) {
    auto client_result = ConnectAndAuth();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Read-only server not available on port " << kPort;
    }
    auto client = std::move(client_result).ValueUnsafe();
    auto opts = GetAuthOptions(*client);

    auto result = client->ExecuteUpdate(opts, "CREATE TABLE test_readonly_table (id INTEGER)");
    ASSERT_FALSE(result.ok()) << "CREATE TABLE should be denied in read-only mode";
}

TEST_F(ReadOnlyTest, ReadOnly_DropTableDenied) {
    auto client_result = ConnectAndAuth();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Read-only server not available on port " << kPort;
    }
    auto client = std::move(client_result).ValueUnsafe();
    auto opts = GetAuthOptions(*client);

    auto result = client->ExecuteUpdate(opts, "DROP TABLE IF EXISTS region");
    ASSERT_FALSE(result.ok()) << "DROP TABLE should be denied in read-only mode";
}

TEST_F(ReadOnlyTest, ReadOnly_UpdateDenied) {
    auto client_result = ConnectAndAuth();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Read-only server not available on port " << kPort;
    }
    auto client = std::move(client_result).ValueUnsafe();
    auto opts = GetAuthOptions(*client);

    auto result = client->ExecuteUpdate(opts, "UPDATE region SET r_name = 'MODIFIED' WHERE r_regionkey = 0");
    ASSERT_FALSE(result.ok()) << "UPDATE should be denied in read-only mode";
}

TEST_F(ReadOnlyTest, ReadOnly_DeleteDenied) {
    auto client_result = ConnectAndAuth();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Read-only server not available on port " << kPort;
    }
    auto client = std::move(client_result).ValueUnsafe();
    auto opts = GetAuthOptions(*client);

    auto result = client->ExecuteUpdate(opts, "DELETE FROM region WHERE r_regionkey = 0");
    ASSERT_FALSE(result.ok()) << "DELETE should be denied in read-only mode";
}

TEST_F(ReadOnlyTest, ReadOnly_AggregateAllowed) {
    auto client_result = ConnectAndAuth();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Read-only server not available on port " << kPort;
    }
    auto client = std::move(client_result).ValueUnsafe();
    auto opts = GetAuthOptions(*client);

    auto info_result = client->Execute(opts, "SELECT COUNT(*) AS cnt FROM region");
    ASSERT_TRUE(info_result.ok()) << "Aggregate queries should work in read-only mode: "
                                   << info_result.status().ToString();
}
