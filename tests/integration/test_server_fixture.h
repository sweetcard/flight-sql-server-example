#pragma once

#include <gtest/gtest.h>
#include <arrow/flight/client.h>
#include <arrow/flight/sql/client.h>
#include <arrow/status.h>
#include <arrow/util/logging.h>
#include <thread>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>

#include "flight_sql_library.h"

namespace fs = std::filesystem;

/// Configuration for a test server instance
struct TestServerConfig {
    int port = 31337;
    std::string database_filename = "data/TPC-H-small.duckdb";
    bool read_only = false;
    int query_timeout = 0;
    bool print_queries = false;
    std::string hostname = "0.0.0.0";
    std::string password = "testing123";
    std::string username = "flight_username";
    std::string tls_cert;
    std::string tls_key;
};

/// CRTP base class for Flight SQL server integration test fixtures.
/// Each derived class provides its own GetConfig() to specify port, DB, etc.
template <typename Derived>
class ServerTestFixture : public ::testing::Test {
protected:
    static std::thread server_thread_;
    static std::atomic<bool> server_started_;
    static std::atomic<bool> server_failed_;

    static void SetUpTestSuite() {
        auto config = Derived::GetConfig();

        server_started_ = false;
        server_failed_ = false;

        // Set required env vars
        setenv("FLIGHT_PASSWORD", config.password.c_str(), 1);

        server_thread_ = std::thread([config]() {
            fs::path db_path(config.database_filename);
            fs::path tls_cert_path(config.tls_cert);
            fs::path tls_key_path(config.tls_key);

            int result = RunFlightSQLServer(
                BackendType::duckdb,
                db_path,
                config.hostname,
                config.port,
                config.username,
                config.password,
                "",  // secret_key - auto-generated
                tls_cert_path,
                tls_key_path,
                fs::path(),  // mtls
                "",  // init_sql_commands
                fs::path(),  // init_sql_commands_file
                config.print_queries,
                config.read_only,
                config.query_timeout,
                "info"
            );

            if (result != 0) {
                server_failed_ = true;
            }
        });

        // Wait for the server to start
        auto config2 = Derived::GetConfig();
        int max_retries = 30;
        for (int i = 0; i < max_retries; ++i) {
            std::this_thread::sleep_for(std::chrono::seconds(1));

            // Try to connect
            std::string uri = "grpc://localhost:" + std::to_string(config2.port);
            auto location_result = arrow::flight::Location::Parse(uri);
            if (!location_result.ok()) continue;

            arrow::flight::FlightClientOptions client_options;
            client_options.disable_server_verification = true;
            auto client_result = arrow::flight::FlightClient::Connect(
                location_result.ValueUnsafe(), client_options);
            if (client_result.ok()) {
                server_started_ = true;
                break;
            }
        }

        if (!server_started_ && !server_failed_) {
            ARROW_LOG(WARNING) << "Server may not have started in time on port "
                               << config2.port;
        }
    }

    static void TearDownTestSuite() {
        // Send SIGINT to trigger graceful shutdown
        // The server runs in the same process, so we just detach
        if (server_thread_.joinable()) {
            server_thread_.detach();
        }
    }

    /// Connect a Flight SQL client to the test server
    arrow::Result<std::unique_ptr<arrow::flight::sql::FlightSqlClient>> ConnectClient() {
        auto config = Derived::GetConfig();
        std::string uri;
        if (!config.tls_cert.empty()) {
            uri = "grpc+tls://localhost:" + std::to_string(config.port);
        } else {
            uri = "grpc://localhost:" + std::to_string(config.port);
        }

        ARROW_ASSIGN_OR_RAISE(auto location, arrow::flight::Location::Parse(uri));

        arrow::flight::FlightClientOptions client_options;
        client_options.disable_server_verification = true;

        ARROW_ASSIGN_OR_RAISE(auto flight_client,
                              arrow::flight::FlightClient::Connect(location, client_options));

        return std::make_unique<arrow::flight::sql::FlightSqlClient>(std::move(flight_client));
    }

    /// Authenticate with the test server using basic auth
    arrow::Result<std::pair<std::string, std::string>> Authenticate(
            arrow::flight::sql::FlightSqlClient &client) {
        auto config = Derived::GetConfig();
        arrow::flight::FlightCallOptions call_options;

        auto result = client.GetFlightClient()->AuthenticateBasicToken(
            call_options, config.username, config.password);

        if (!result.ok()) {
            return result.status();
        }

        return result.ValueUnsafe();
    }

    /// Execute a query and return the result as a string
    arrow::Result<std::shared_ptr<arrow::RecordBatch>> ExecuteQuery(
            arrow::flight::sql::FlightSqlClient &client,
            const arrow::flight::FlightCallOptions &call_options,
            const std::string &query) {
        ARROW_ASSIGN_OR_RAISE(auto info, client.Execute(call_options, query));
        if (info->endpoints().empty()) {
            return arrow::Status::Invalid("No endpoints returned");
        }

        ARROW_ASSIGN_OR_RAISE(auto reader,
                              client.DoGet(call_options, info->endpoints()[0].ticket));

        ARROW_ASSIGN_OR_RAISE(auto table, reader->ToTable());
        if (table->num_rows() == 0) {
            return arrow::Status::Invalid("Empty result set");
        }

        return table->CombineChunksToBatch();
    }
};

template <typename Derived>
std::thread ServerTestFixture<Derived>::server_thread_;

template <typename Derived>
std::atomic<bool> ServerTestFixture<Derived>::server_started_{false};

template <typename Derived>
std::atomic<bool> ServerTestFixture<Derived>::server_failed_{false};
