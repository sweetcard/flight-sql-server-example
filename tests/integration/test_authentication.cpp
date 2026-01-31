#include <gtest/gtest.h>
#include <arrow/flight/client.h>
#include <arrow/flight/sql/client.h>
#include <arrow/util/logging.h>
#include "test_util.h"

namespace flight = arrow::flight;
namespace flightsql = arrow::flight::sql;

/// Authentication tests use a standalone connection approach (no persistent server fixture)
/// since each test needs to verify different auth scenarios independently.

class AuthenticationTest : public ::testing::Test {
protected:
    static constexpr int kPort = 31337;
    static constexpr const char* kHost = "localhost";
    static constexpr const char* kUsername = "flight_username";
    static constexpr const char* kPassword = "testing123";

    arrow::Result<std::unique_ptr<flightsql::FlightSqlClient>> ConnectClient() {
        std::string uri = "grpc+tls://" + std::string(kHost) + ":" + std::to_string(kPort);
        ARROW_ASSIGN_OR_RAISE(auto location, flight::Location::Parse(uri));

        flight::FlightClientOptions options;
        options.disable_server_verification = true;
        ARROW_ASSIGN_OR_RAISE(auto client, flight::FlightClient::Connect(location, options));

        return std::make_unique<flightsql::FlightSqlClient>(std::move(client));
    }
};

TEST_F(AuthenticationTest, Auth_ValidCredentials) {
    auto client_result = ConnectClient();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Server not available: " << client_result.status().ToString();
    }
    auto client = std::move(client_result).ValueUnsafe();

    flight::FlightCallOptions call_options;
    auto auth_result = client->GetFlightClient()->AuthenticateBasicToken(
        call_options, kUsername, kPassword);

    ASSERT_TRUE(auth_result.ok()) << "Auth failed: " << auth_result.status().ToString();
    auto token_pair = auth_result.ValueUnsafe();
    ASSERT_FALSE(token_pair.second.empty()) << "Bearer token should not be empty";
}

TEST_F(AuthenticationTest, Auth_WrongPassword) {
    auto client_result = ConnectClient();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Server not available";
    }
    auto client = std::move(client_result).ValueUnsafe();

    flight::FlightCallOptions call_options;
    auto auth_result = client->GetFlightClient()->AuthenticateBasicToken(
        call_options, kUsername, "wrong_password");

    ASSERT_FALSE(auth_result.ok()) << "Auth should fail with wrong password";
}

TEST_F(AuthenticationTest, Auth_WrongUsername) {
    auto client_result = ConnectClient();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Server not available";
    }
    auto client = std::move(client_result).ValueUnsafe();

    flight::FlightCallOptions call_options;
    auto auth_result = client->GetFlightClient()->AuthenticateBasicToken(
        call_options, "wrong_username", kPassword);

    ASSERT_FALSE(auth_result.ok()) << "Auth should fail with wrong username";
}

TEST_F(AuthenticationTest, Auth_ForgedBearerToken) {
    auto client_result = ConnectClient();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Server not available";
    }
    auto client = std::move(client_result).ValueUnsafe();

    // Try to use a forged bearer token directly
    flight::FlightCallOptions call_options;
    call_options.headers.push_back({"authorization", "Bearer forged.invalid.token"});

    auto info_result = client->Execute(call_options, "SELECT 1");
    ASSERT_FALSE(info_result.ok()) << "Forged bearer token should be rejected";
}

TEST_F(AuthenticationTest, Auth_EmptyBearerToken) {
    auto client_result = ConnectClient();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Server not available";
    }
    auto client = std::move(client_result).ValueUnsafe();

    flight::FlightCallOptions call_options;
    call_options.headers.push_back({"authorization", "Bearer "});

    auto info_result = client->Execute(call_options, "SELECT 1");
    ASSERT_FALSE(info_result.ok()) << "Empty bearer token should be rejected";
}

TEST_F(AuthenticationTest, Auth_TokenPersistAcrossQueries) {
    auto client_result = ConnectClient();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Server not available";
    }
    auto client = std::move(client_result).ValueUnsafe();

    flight::FlightCallOptions call_options;
    auto auth_result = client->GetFlightClient()->AuthenticateBasicToken(
        call_options, kUsername, kPassword);
    ASSERT_TRUE(auth_result.ok()) << "Auth failed: " << auth_result.status().ToString();

    auto token_pair = auth_result.ValueUnsafe();

    // Use the token for multiple queries
    flight::FlightCallOptions query_options;
    query_options.headers.push_back({token_pair.first, token_pair.second});

    for (int i = 0; i < 3; ++i) {
        auto info_result = client->Execute(query_options, "SELECT " + std::to_string(i + 1));
        ASSERT_TRUE(info_result.ok()) << "Query " << i << " failed: " << info_result.status().ToString();
    }
}

TEST_F(AuthenticationTest, Auth_SQLInjectionInCredentials) {
    auto client_result = ConnectClient();
    if (!client_result.ok()) {
        GTEST_SKIP() << "Server not available";
    }
    auto client = std::move(client_result).ValueUnsafe();

    flight::FlightCallOptions call_options;

    // SQL injection attempt in username
    auto auth_result = client->GetFlightClient()->AuthenticateBasicToken(
        call_options, "' OR '1'='1", kPassword);
    ASSERT_FALSE(auth_result.ok()) << "SQL injection in username should be rejected";

    // SQL injection attempt in password
    auto auth_result2 = client->GetFlightClient()->AuthenticateBasicToken(
        call_options, kUsername, "' OR '1'='1");
    ASSERT_FALSE(auth_result2.ok()) << "SQL injection in password should be rejected";
}
