// flight_sql_library.h
#pragma once

#include <filesystem>
#include "version.h"

// Constants
const std::string FLIGHT_SQL_SERVER_VERSION = PROJECT_VERSION;
const std::string DEFAULT_FLIGHT_HOSTNAME = "0.0.0.0";
const std::string DEFAULT_FLIGHT_USERNAME = "flight_username";
const int DEFAULT_FLIGHT_PORT = 31337;
const int DEFAULT_HEALTH_PORT = 31338;

enum class BackendType {
    duckdb,
    sqlite
};

namespace fs = std::filesystem;

/**
 * @brief Run a Flight SQL Server with the specified configuration.
 *
 * This function initializes and runs a Flight SQL Server with the given parameters.
 *
 * @param backend The backend to use (duckdb or sqlite).
 * @param database_filename The path to the database file.
 * @param hostname The hostname for the Flight SQL Server.
 * @param port The port to listen on for the Flight SQL Server. Default is DEFAULT_FLIGHT_PORT
 * @param username The username to use for authentication.
 * @param password The password for authentication.
 * @param secret_key The secret key for authentication.
 * @param tls_cert_path The path to the TLS certificate file (PEM format).
 * @param tls_key_path The path to the TLS private key file (PEM format).
 * @param mtls_ca_cert_path The path to the mTLS CA certificate file.
 * @param init_sql_commands The initial SQL commands to execute.
 * @param init_sql_commands_file The path to a file containing initial SQL commands.
 * @param print_queries Set to true if SQL queries should be printed.
 * @param read_only Set to true to open the database in read-only mode.
 * @param query_timeout Query timeout in seconds (0 = no timeout).
 * @param log_level Log level: debug, info, warn, error.
 *
 * @return Returns an integer status code. 0 indicates success.
 */

extern "C" {
int RunFlightSQLServer(
        const BackendType backend,
        fs::path &database_filename,
        std::string hostname = "",
        const int &port = DEFAULT_FLIGHT_PORT,
        std::string username = "",
        std::string password = "",
        std::string secret_key = "",
        fs::path tls_cert_path = fs::path(),
        fs::path tls_key_path = fs::path(),
        fs::path mtls_ca_cert_path = fs::path(),
        std::string init_sql_commands = "",
        fs::path init_sql_commands_file = fs::path(),
        const bool &print_queries = false,
        const bool &read_only = false,
        const int &query_timeout = 0,
        const std::string &log_level = "info"
);
}
