/**
 * Health Check integration tests.
 *
 * These tests verify that basic health check functionality works:
 * - Default SELECT 1 health check
 * - Query execution alongside health probes
 * - Server responds to health queries
 *
 * Requires a server running on port 31390.
 */

#include "test_server_fixture.h"
#include "test_util.h"

class HealthCheckTestConfig : public ServerTestFixture<HealthCheckTestConfig> {
public:
    static TestServerConfig GetConfig() {
        TestServerConfig config;
        config.port = 31390;
        config.database_filename = "data/TPC-H-small.duckdb";
        config.tls_cert = "tls/cert0.pem";
        config.tls_key = "tls/cert0.key";
        return config;
    }
};

using HealthCheckTest = HealthCheckTestConfig;

TEST_F(HealthCheckTest, DefaultQuery) {
    // Verify the server responds to a basic SELECT 1 health probe
    auto client_result = ConnectClient();
    ASSERT_ARROW_OK(client_result);
    auto &client = *client_result.ValueUnsafe();

    auto auth_result = Authenticate(client);
    ASSERT_ARROW_OK(auth_result);
    auto token_pair = auth_result.ValueUnsafe();

    arrow::flight::FlightCallOptions call_options;
    call_options.headers.push_back(token_pair);

    auto batch_result = ExecuteQuery(client, call_options, "SELECT 1 AS health");
    ASSERT_ARROW_OK(batch_result);
    auto batch = batch_result.ValueUnsafe();
    ASSERT_EQ(batch->num_rows(), 1);
}

TEST_F(HealthCheckTest, CustomQuery) {
    // Verify that a custom health check query (e.g., SELECT version()) works
    auto client_result = ConnectClient();
    ASSERT_ARROW_OK(client_result);
    auto &client = *client_result.ValueUnsafe();

    auto auth_result = Authenticate(client);
    ASSERT_ARROW_OK(auth_result);
    auto token_pair = auth_result.ValueUnsafe();

    arrow::flight::FlightCallOptions call_options;
    call_options.headers.push_back(token_pair);

    auto batch_result = ExecuteQuery(client, call_options, "SELECT version() AS ver");
    ASSERT_ARROW_OK(batch_result);
    auto batch = batch_result.ValueUnsafe();
    ASSERT_EQ(batch->num_rows(), 1);
}

TEST_F(HealthCheckTest, QueryExecutionStillWorks) {
    // Verify that normal queries work alongside health probes
    auto client_result = ConnectClient();
    ASSERT_ARROW_OK(client_result);
    auto &client = *client_result.ValueUnsafe();

    auto auth_result = Authenticate(client);
    ASSERT_ARROW_OK(auth_result);
    auto token_pair = auth_result.ValueUnsafe();

    arrow::flight::FlightCallOptions call_options;
    call_options.headers.push_back(token_pair);

    // Run health probe
    auto health_result = ExecuteQuery(client, call_options, "SELECT 1 AS health");
    ASSERT_ARROW_OK(health_result);

    // Run actual data query
    auto data_result = ExecuteQuery(client, call_options, "SELECT COUNT(*) AS cnt FROM region");
    ASSERT_ARROW_OK(data_result);
    auto batch = data_result.ValueUnsafe();
    ASSERT_EQ(batch->num_rows(), 1);

    // Run another health probe
    auto health_result2 = ExecuteQuery(client, call_options, "SELECT 1 AS health");
    ASSERT_ARROW_OK(health_result2);
}

TEST_F(HealthCheckTest, MultipleHealthProbes) {
    // Verify the server handles rapid successive health probes
    auto client_result = ConnectClient();
    ASSERT_ARROW_OK(client_result);
    auto &client = *client_result.ValueUnsafe();

    auto auth_result = Authenticate(client);
    ASSERT_ARROW_OK(auth_result);
    auto token_pair = auth_result.ValueUnsafe();

    arrow::flight::FlightCallOptions call_options;
    call_options.headers.push_back(token_pair);

    for (int i = 0; i < 10; ++i) {
        auto batch_result = ExecuteQuery(client, call_options, "SELECT 1 AS health");
        ASSERT_ARROW_OK(batch_result);
        ASSERT_EQ(batch_result.ValueUnsafe()->num_rows(), 1);
    }
}
