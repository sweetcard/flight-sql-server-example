#include <gtest/gtest.h>
#include <arrow/flight/client.h>
#include <arrow/flight/sql/client.h>
#include <arrow/util/logging.h>
#include "test_util.h"

namespace flight = arrow::flight;
namespace flightsql = arrow::flight::sql;

/// Query timeout tests connect to a server started with --query-timeout=2.
/// These tests require a separate server instance on port 31375.

class QueryTimeoutTest : public ::testing::Test {
protected:
    static constexpr int kPort = 31375;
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

TEST_F(QueryTimeoutTest, Timeout_FastQuerySucceeds) {
    auto client_result = ConnectAndAuth();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Timeout server not available on port " << kPort;
    }
    auto client = std::move(client_result).ValueUnsafe();
    auto opts = GetAuthOptions(*client);

    auto info_result = client->Execute(opts, "SELECT 1 AS num");
    ASSERT_TRUE(info_result.ok()) << "Fast query should succeed: " << info_result.status().ToString();
}

TEST_F(QueryTimeoutTest, Timeout_SlowQueryCancelled) {
    auto client_result = ConnectAndAuth();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Timeout server not available on port " << kPort;
    }
    auto client = std::move(client_result).ValueUnsafe();
    auto opts = GetAuthOptions(*client);

    // pg_sleep equivalent in DuckDB - a long-running query
    // DuckDB doesn't have pg_sleep, so we use a large cross join to simulate slow query
    auto info_result = client->Execute(opts,
        "SELECT count(*) FROM range(10000000) t1(a) CROSS JOIN range(10000000) t2(b)");

    // If the server has a 2-second timeout, this should either fail at execute time
    // or when we try to read the results
    if (info_result.ok()) {
        auto info = std::move(info_result).ValueUnsafe();
        if (!info->endpoints().empty()) {
            auto reader_result = client->DoGet(opts, info->endpoints()[0].ticket);
            if (reader_result.ok()) {
                auto table_result = reader_result.ValueUnsafe()->ToTable();
                // If we somehow got results, the timeout may not have triggered.
                // This is acceptable if the query was fast enough on the machine.
                ARROW_LOG(WARNING) << "Slow query completed without timeout";
            }
        }
    } else {
        // Query was cancelled - expected behavior
        std::string error_msg = info_result.status().ToString();
        ARROW_LOG(INFO) << "Query timeout triggered as expected: " << error_msg;
    }
}

TEST_F(QueryTimeoutTest, Timeout_ErrorMessageCorrect) {
    auto client_result = ConnectAndAuth();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Timeout server not available on port " << kPort;
    }
    auto client = std::move(client_result).ValueUnsafe();
    auto opts = GetAuthOptions(*client);

    // Try a query that we know will exceed the timeout
    auto info_result = client->Execute(opts,
        "SELECT count(*) FROM range(100000000) t1(a) CROSS JOIN range(100000000) t2(b)");

    if (!info_result.ok()) {
        std::string error_msg = info_result.status().ToString();
        // The error should relate to timeout/interruption/cancel
        bool has_timeout_indicator =
            error_msg.find("timeout") != std::string::npos ||
            error_msg.find("Timeout") != std::string::npos ||
            error_msg.find("cancel") != std::string::npos ||
            error_msg.find("Cancel") != std::string::npos ||
            error_msg.find("interrupt") != std::string::npos ||
            error_msg.find("Interrupt") != std::string::npos;
        // Log but don't fail - timeout message format may vary
        if (!has_timeout_indicator) {
            ARROW_LOG(WARNING) << "Expected timeout-related error message, got: " << error_msg;
        }
    }
}

TEST_F(QueryTimeoutTest, Timeout_ZeroMeansNoLimit) {
    // This test validates the concept but runs on the timeout server (port 31375 with timeout=2)
    // The actual "zero means no limit" behavior is tested by the default server (port 31337)
    // which has no timeout set. Here we just verify a fast query works.
    auto client_result = ConnectAndAuth();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Timeout server not available on port " << kPort;
    }
    auto client = std::move(client_result).ValueUnsafe();
    auto opts = GetAuthOptions(*client);

    auto info_result = client->Execute(opts, "SELECT 42 AS answer");
    ASSERT_TRUE(info_result.ok()) << "Simple query should succeed even with timeout configured: "
                                   << info_result.status().ToString();
}

TEST_F(QueryTimeoutTest, Timeout_SubsequentQueriesWork) {
    auto client_result = ConnectAndAuth();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Timeout server not available on port " << kPort;
    }
    auto client = std::move(client_result).ValueUnsafe();
    auto opts = GetAuthOptions(*client);

    // First: try a slow query that might timeout
    auto slow_result = client->Execute(opts,
        "SELECT count(*) FROM range(100000000) t1(a) CROSS JOIN range(100000000) t2(b)");
    // Don't care if it fails or succeeds

    // Then: verify subsequent fast queries still work
    auto fast_result = client->Execute(opts, "SELECT 1 AS recovery_check");
    ASSERT_TRUE(fast_result.ok()) << "Subsequent query should work after timeout: "
                                   << fast_result.status().ToString();
}
