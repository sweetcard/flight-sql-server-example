#include "include/flight_sql_library.h"

#include <cstdlib>
#include <csignal>
#include <iomanip>
#include <iostream>
#include <filesystem>
#include <regex>
#include <vector>
#include <arrow/flight/client.h>
#include <arrow/flight/sql/server.h>
#include <arrow/util/logging.h>
#include <arrow/record_batch.h>
#include <boost/algorithm/string.hpp>
#include <boost/uuid/uuid.hpp>
#include <boost/uuid/uuid_generators.hpp>

#ifdef __APPLE__
#include <sys/sysctl.h>
#include <mach/mach.h>
#endif
#ifdef __linux__
#include <sys/sysinfo.h>
#include <fstream>
#endif
#include <sys/utsname.h>
#include <thread>

#ifdef HAS_GRPC_REFLECTION
#include <grpcpp/ext/proto_server_reflection_plugin.h>
#endif

#ifdef BUILD_SQLITE_BACKEND
#include "sqlite_server.h"
#endif
#include "duckdb_server.h"
#include "include/flight_sql_security.h"


namespace flight = arrow::flight;
namespace flightsql = arrow::flight::sql;

const int port = 31337;

#define RUN_INIT_COMMANDS(serverType, init_sql_commands) \
    do { \
        if (init_sql_commands != "") { \
            std::regex regex_pattern(";(?=(?:[^']*'[^']*')*[^']*$)"); \
            std::sregex_token_iterator iter(init_sql_commands.begin(), init_sql_commands.end(), regex_pattern, -1); \
            std::sregex_token_iterator end; \
            while (iter != end) { \
                std::string init_sql_command = *iter; \
                if (init_sql_command.empty()) continue; \
                ARROW_LOG(INFO) << "Running Init SQL command: " << init_sql_command << ";"; \
                ARROW_RETURN_NOT_OK(serverType->ExecuteSql(init_sql_command)); \
                ++iter; \
            } \
        } \
    } while (false)

/// Print system information at startup (OS, CPU, memory)
void PrintSystemInfo() {
    struct utsname sys_info;
    if (uname(&sys_info) == 0) {
        ARROW_LOG(INFO) << "System: " << sys_info.sysname << " " << sys_info.release
                        << " " << sys_info.machine;
        std::cout << "System: " << sys_info.sysname << " " << sys_info.release
                  << " " << sys_info.machine << std::endl;
    }

    unsigned int cpu_count = std::thread::hardware_concurrency();
    ARROW_LOG(INFO) << "CPU cores: " << cpu_count;
    std::cout << "CPU cores: " << cpu_count << std::endl;

#ifdef __APPLE__
    int64_t memsize;
    size_t len = sizeof(memsize);
    if (sysctlbyname("hw.memsize", &memsize, &len, nullptr, 0) == 0) {
        double gb = static_cast<double>(memsize) / (1024.0 * 1024.0 * 1024.0);
        ARROW_LOG(INFO) << "Total memory: " << std::fixed << std::setprecision(1) << gb << " GB";
        std::cout << "Total memory: " << std::fixed << std::setprecision(1) << gb << " GB" << std::endl;
    }
#endif
#ifdef __linux__
    struct sysinfo si;
    if (sysinfo(&si) == 0) {
        double gb = static_cast<double>(si.totalram) * si.mem_unit / (1024.0 * 1024.0 * 1024.0);
        ARROW_LOG(INFO) << "Total memory: " << std::fixed << std::setprecision(1) << gb << " GB";
        std::cout << "Total memory: " << std::fixed << std::setprecision(1) << gb << " GB" << std::endl;
    }
#endif
}

/// Set Arrow log level from string
void SetLogLevel(const std::string &level) {
    arrow::util::ArrowLogLevel severity = arrow::util::ArrowLogLevel::ARROW_INFO;
    if (level == "debug") {
        severity = arrow::util::ArrowLogLevel::ARROW_DEBUG;
    } else if (level == "info") {
        severity = arrow::util::ArrowLogLevel::ARROW_INFO;
    } else if (level == "warn" || level == "warning") {
        severity = arrow::util::ArrowLogLevel::ARROW_WARNING;
    } else if (level == "error") {
        severity = arrow::util::ArrowLogLevel::ARROW_ERROR;
    }
    arrow::util::ArrowLog::StartArrowLog("flight_sql_server", severity);
}

arrow::Result<std::shared_ptr<arrow::flight::sql::FlightSqlServerBase>> FlightSQLServerBuilder(
        const BackendType backend,
        const fs::path &database_filename,
        const std::string &hostname,
        const int &port,
        const std::string &username,
        const std::string &password,
        const std::string &secret_key,
        const fs::path &tls_cert_path,
        const fs::path &tls_key_path,
        const fs::path &mtls_ca_cert_path,
        const std::string &init_sql_commands,
        const bool &print_queries,
        const bool &read_only,
        const int &query_timeout
) {
    ARROW_ASSIGN_OR_RAISE(auto location,
                          (!tls_cert_path.empty())
                          ? arrow::flight::Location::ForGrpcTls(
                                  hostname, port)
                          : arrow::flight::Location::ForGrpcTcp(
                                  hostname, port));

    ARROW_LOG(INFO) << "Apache Arrow version: " << ARROW_VERSION_STRING;
    std::cout << "Apache Arrow version: " << ARROW_VERSION_STRING << std::endl;

    arrow::flight::FlightServerOptions options(location);

    if (!tls_cert_path.empty() && !tls_key_path.empty()) {
        ARROW_CHECK_OK(arrow::flight::SecurityUtilities::FlightServerTlsCertificates(tls_cert_path, tls_key_path,
                                                                                     &options.tls_certificates));
    } else {
        ARROW_LOG(WARNING) << "TLS is disabled for the Flight SQL server - this is insecure.";
        std::cout << "WARNING - TLS is disabled for the Flight SQL server - this is insecure." << std::endl;
    }

    // Setup authentication middleware (using the same TLS certificate keypair)
    auto header_middleware = std::make_shared<arrow::flight::HeaderAuthServerMiddlewareFactory>(
            username, password, secret_key);
    auto bearer_middleware = std::make_shared<arrow::flight::BearerAuthServerMiddlewareFactory>(
            secret_key);

    options.auth_handler = std::make_unique<arrow::flight::NoOpAuthHandler>();
    options.middleware.push_back({"header-auth-server", header_middleware});
    options.middleware.push_back({"bearer-auth-server", bearer_middleware});

    if (!mtls_ca_cert_path.empty()) {
        ARROW_LOG(INFO) << "Using mTLS CA certificate: " << mtls_ca_cert_path;
        std::cout << "Using mTLS CA certificate: " << mtls_ca_cert_path << std::endl;
        ARROW_CHECK_OK(arrow::flight::SecurityUtilities::FlightServerMtlsCACertificate(mtls_ca_cert_path,
                                                                                       &options.root_certificates));
        options.verify_client = true;
    }

#ifdef HAS_GRPC_REFLECTION
    // Enable gRPC server reflection for service discovery
    grpc::reflection::InitProtoReflectionServerBuilderPlugin();
    ARROW_LOG(INFO) << "gRPC server reflection enabled";
    std::cout << "gRPC server reflection enabled" << std::endl;
#endif

    std::shared_ptr<arrow::flight::sql::FlightSqlServerBase> server = nullptr;

    std::string db_type = "";
    if (backend == BackendType::sqlite) {
#ifdef BUILD_SQLITE_BACKEND
        std::cerr << "WARNING: SQLite backend is deprecated and will be removed in a future release. "
                  << "Please migrate to DuckDB backend." << std::endl;
        db_type = "SQLite";
        std::shared_ptr<arrow::flight::sql::sqlite::SQLiteFlightSqlServer> sqlite_server = nullptr;
        ARROW_ASSIGN_OR_RAISE(sqlite_server,
                              arrow::flight::sql::sqlite::SQLiteFlightSqlServer::Create(database_filename)
        )
        RUN_INIT_COMMANDS(sqlite_server, init_sql_commands);
        server = sqlite_server;
#else
        return arrow::Status::Invalid(
            "SQLite backend is not available. Rebuild with -DBUILD_SQLITE_BACKEND=ON to enable it (deprecated).");
#endif
    } else if (backend == BackendType::duckdb) {
        db_type = "DuckDB";
        std::shared_ptr<arrow::flight::sql::duckdbflight::DuckDBFlightSqlServer> duckdb_server = nullptr;
        duckdb::DBConfig config;
        ARROW_ASSIGN_OR_RAISE(duckdb_server,
                              arrow::flight::sql::duckdbflight::DuckDBFlightSqlServer::Create(database_filename, config,
                                                                                              print_queries,
                                                                                              read_only,
                                                                                              query_timeout)
        )
        // Run additional commands (first) for the DuckDB back-end...
        std::string duckdb_init_sql_commands =
            "SET autoinstall_known_extensions = true; SET autoload_known_extensions = true;"
            "INSTALL httpfs; LOAD httpfs; INSTALL aws; LOAD aws;"
            "INSTALL iceberg; LOAD iceberg; INSTALL icu; LOAD icu;"
            "INSTALL json; LOAD json; INSTALL spatial; LOAD spatial;"
            "INSTALL fts; LOAD fts; INSTALL inet; LOAD inet;"
            "INSTALL excel; LOAD excel; INSTALL delta; LOAD delta;";

        duckdb_init_sql_commands += init_sql_commands;
        RUN_INIT_COMMANDS(duckdb_server, duckdb_init_sql_commands);
        server = duckdb_server;
    }

    ARROW_LOG(INFO) << "Using database file: " << database_filename;
    std::cout << "Using database file: " << database_filename << std::endl;

    ARROW_LOG(INFO) << "Print Queries option is set to: " << std::boolalpha << print_queries;
    std::cout << "Print Queries option is set to: " << std::boolalpha << print_queries << std::endl;

    if (read_only) {
        ARROW_LOG(INFO) << "Read-only mode: enabled";
        std::cout << "Read-only mode: enabled" << std::endl;
    }

    if (query_timeout > 0) {
        ARROW_LOG(INFO) << "Query timeout: " << query_timeout << " seconds";
        std::cout << "Query timeout: " << query_timeout << " seconds" << std::endl;
    }

    if (server != nullptr) {
        ARROW_CHECK_OK(server->Init(options));

        // Exit with a clean error code (0) on SIGTERM and SIGINT
        ARROW_CHECK_OK(server->SetShutdownOnSignals({SIGTERM, SIGINT}));

        ARROW_LOG(INFO) << "Apache Arrow Flight SQL server version: " << FLIGHT_SQL_SERVER_VERSION
                        << " - with engine: " << db_type
                        << " - will listen on " << server->location().ToString();
        std::cout << "Apache Arrow Flight SQL server version: " << FLIGHT_SQL_SERVER_VERSION << " - with engine: " << db_type << " - will listen on "
                  << server->location().ToString() << std::endl;

        return server;
    } else {
        std::string err_msg = "Unable to create the Flight SQL Server";
        return arrow::Status::Invalid(err_msg);
    }
}

std::string SafeGetEnvVarValue(const std::string &env_var_name) {
    auto env_var_value = std::getenv(env_var_name.c_str());
    if (env_var_value) {
        return std::string(env_var_value);
    } else {
        return "";
    }
}

arrow::Result<std::shared_ptr<arrow::flight::sql::FlightSqlServerBase>> CreateFlightSQLServer(
        const BackendType backend,
        fs::path &database_filename,
        std::string hostname,
        const int &port,
        std::string username,
        std::string password,
        std::string secret_key,
        fs::path tls_cert_path,
        fs::path tls_key_path,
        fs::path mtls_ca_cert_path,
        std::string init_sql_commands,
        fs::path init_sql_commands_file,
        const bool &print_queries,
        const bool &read_only,
        const int &query_timeout
) {
    // Validate and default the arguments to env var values where applicable
    if (database_filename.empty()) {
        return arrow::Status::Invalid("The database filename was not provided!");
    } else {
        // We do not check for existence of the database file, b/c they may want to create a new one
        database_filename = fs::absolute(database_filename);
    }

    if (hostname.empty()) {
        hostname = SafeGetEnvVarValue("FLIGHT_HOSTNAME");
        if (hostname.empty()) {
            hostname = DEFAULT_FLIGHT_HOSTNAME;
        }
    }

    if (username.empty()) {
        username = SafeGetEnvVarValue("FLIGHT_USERNAME");
        if (username.empty()) {
            username = DEFAULT_FLIGHT_USERNAME;
        }
    }

    if (password.empty()) {
        password = SafeGetEnvVarValue("FLIGHT_PASSWORD");
        if (password.empty()) {
            return arrow::Status::Invalid(
                    "The Flight SQL Server password is empty and env var: 'FLIGHT_PASSWORD' is not set.  Pass a value to this argument to secure the server.");
        }
    }

    if (secret_key.empty()) {
        secret_key = SafeGetEnvVarValue("SECRET_KEY");
        if (secret_key.empty()) {
            // Generate a random secret key
            boost::uuids::uuid uuid = boost::uuids::random_generator()();
            secret_key = "SECRET-" + boost::uuids::to_string(uuid);
        }
    }

    if (!tls_cert_path.empty()) {
        tls_cert_path = fs::absolute(tls_cert_path);
        if (!fs::exists(tls_cert_path)) {
            return arrow::Status::Invalid("TLS certificate file does not exist: " + tls_cert_path.string());
        }

        if (tls_key_path.empty()) {
            return arrow::Status::Invalid("tls_key_path was not specified (when tls_cert_path WAS specified)");
        } else {
            tls_key_path = fs::absolute(tls_key_path);
            if (!fs::exists(tls_key_path)) {
                return arrow::Status::Invalid("TLS key file does not exist: " + tls_key_path.string());
            }
        }
    }

    if (init_sql_commands.empty()) {
        init_sql_commands = SafeGetEnvVarValue("INIT_SQL_COMMANDS");
    }

    if (init_sql_commands_file.empty()) {
        init_sql_commands_file = fs::path(SafeGetEnvVarValue("INIT_SQL_COMMANDS_FILE"));
        if (!init_sql_commands_file.empty()) {
            init_sql_commands_file = fs::absolute(init_sql_commands_file);
            if (!fs::exists(init_sql_commands_file)) {
                return arrow::Status::Invalid(
                        "INIT_SQL_COMMANDS_FILE does not exist: " + init_sql_commands_file.string());
            } else {
                std::ifstream ifs(init_sql_commands_file);
                std::string init_sql_commands_file_contents((std::istreambuf_iterator<char>(ifs)),
                                                            (std::istreambuf_iterator<char>()));
                init_sql_commands += init_sql_commands_file_contents;
            }
        }
    }

    if (!mtls_ca_cert_path.empty()) {
        mtls_ca_cert_path = fs::absolute(mtls_ca_cert_path);
        if (!fs::exists(mtls_ca_cert_path)) {
            return arrow::Status::Invalid("mTLS CA certificate file does not exist: " + mtls_ca_cert_path.string());
        }
    }

    return FlightSQLServerBuilder(backend, database_filename, hostname, port, username, password, secret_key,
                                  tls_cert_path, tls_key_path, mtls_ca_cert_path, init_sql_commands,
                                  print_queries, read_only, query_timeout);
}

arrow::Status StartFlightSQLServer(std::shared_ptr<arrow::flight::sql::FlightSqlServerBase> server) {

    return arrow::Status::OK();
}

int RunFlightSQLServer(
        const BackendType backend,
        fs::path &database_filename,
        std::string hostname,
        const int &port,
        std::string username,
        std::string password,
        std::string secret_key,
        fs::path tls_cert_path,
        fs::path tls_key_path,
        fs::path mtls_ca_cert_path,
        std::string init_sql_commands,
        fs::path init_sql_commands_file,
        const bool &print_queries,
        const bool &read_only,
        const int &query_timeout,
        const std::string &log_level
) {
    // Configure logging
    SetLogLevel(log_level);

    // Print system information
    PrintSystemInfo();

    auto create_server_result = CreateFlightSQLServer(backend, database_filename, hostname, port, username, password,
                                                      secret_key, tls_cert_path, tls_key_path, mtls_ca_cert_path,
                                                      init_sql_commands, init_sql_commands_file, print_queries,
                                                      read_only, query_timeout);

    if (create_server_result.ok()) {
        auto server_ptr = create_server_result.ValueOrDie();
        ARROW_LOG(INFO) << "Flight SQL server - started";
        std::cout << "Flight SQL server - started" << std::endl;
        ARROW_CHECK_OK(server_ptr->Serve());
        return EXIT_SUCCESS;
    } else {
        // Handle the error
        ARROW_LOG(ERROR) << "Error: " << create_server_result.status().ToString();
        std::cerr << "Error: " << create_server_result.status().ToString() << std::endl;
        return EXIT_FAILURE;
    }
}
