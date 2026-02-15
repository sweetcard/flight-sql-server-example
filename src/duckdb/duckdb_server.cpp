// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "duckdb_server.h"

#include <duckdb.hpp>

#include <boost/algorithm/string.hpp>
#include <condition_variable>
#include <deque>
#include <map>
#include <queue>
#include <random>
#include <sstream>
#include <mutex>
#include <future>
#include <chrono>
#include <thread>
#include <atomic>

#include <arrow/api.h>
#include <arrow/flight/sql/server.h>
#include "arrow/util/logging.h"

#include "duckdb_sql_info.h"
#include "duckdb_statement.h"
#include "duckdb_statement_batch_reader.h"
#include "duckdb_tables_schema_batch_reader.h"
#include "duckdb/main/prepared_statement.hpp"

namespace arrow {
    namespace flight {
        namespace sql {
            namespace duckdbflight {

                namespace {

                    struct ParameterizedQuery {
                        std::string sql;
                        duckdb::vector<duckdb::Value> params;
                    };

                    /// Convert an Arrow Scalar to a DuckDB Value with proper type mapping.
                    /// Handles NULL values correctly (as SQL NULL, not the string "null").
                    duckdb::Value ArrowScalarToDuckDBValue(const std::shared_ptr<Scalar> &scalar) {
                        // NULL check — all types
                        if (!scalar->is_valid) {
                            return duckdb::Value();  // SQL NULL
                        }

                        switch (scalar->type->id()) {
                            // Boolean
                            case Type::BOOL:
                                return duckdb::Value::BOOLEAN(
                                    std::static_pointer_cast<BooleanScalar>(scalar)->value);

                            // Signed integers
                            case Type::INT8:
                                return duckdb::Value::TINYINT(
                                    std::static_pointer_cast<Int8Scalar>(scalar)->value);
                            case Type::INT16:
                                return duckdb::Value::SMALLINT(
                                    std::static_pointer_cast<Int16Scalar>(scalar)->value);
                            case Type::INT32:
                                return duckdb::Value::INTEGER(
                                    std::static_pointer_cast<Int32Scalar>(scalar)->value);
                            case Type::INT64:
                                return duckdb::Value::BIGINT(
                                    std::static_pointer_cast<Int64Scalar>(scalar)->value);

                            // Unsigned integers
                            case Type::UINT8:
                                return duckdb::Value::UTINYINT(
                                    std::static_pointer_cast<UInt8Scalar>(scalar)->value);
                            case Type::UINT16:
                                return duckdb::Value::USMALLINT(
                                    std::static_pointer_cast<UInt16Scalar>(scalar)->value);
                            case Type::UINT32:
                                return duckdb::Value::UINTEGER(
                                    std::static_pointer_cast<UInt32Scalar>(scalar)->value);
                            case Type::UINT64:
                                return duckdb::Value::UBIGINT(
                                    std::static_pointer_cast<UInt64Scalar>(scalar)->value);

                            // Floating point
                            case Type::FLOAT:
                                return duckdb::Value::FLOAT(
                                    std::static_pointer_cast<FloatScalar>(scalar)->value);
                            case Type::DOUBLE:
                                return duckdb::Value::DOUBLE(
                                    std::static_pointer_cast<DoubleScalar>(scalar)->value);

                            // String types
                            case Type::STRING:
                                return duckdb::Value(
                                    std::static_pointer_cast<StringScalar>(scalar)->value->ToString());
                            case Type::LARGE_STRING:
                                return duckdb::Value(
                                    std::static_pointer_cast<LargeStringScalar>(scalar)->value->ToString());

                            // Binary types
                            case Type::BINARY: {
                                auto bin = std::static_pointer_cast<BinaryScalar>(scalar);
                                return duckdb::Value::BLOB(
                                    reinterpret_cast<duckdb::const_data_ptr_t>(bin->value->data()),
                                    bin->value->size());
                            }
                            case Type::LARGE_BINARY: {
                                auto bin = std::static_pointer_cast<LargeBinaryScalar>(scalar);
                                return duckdb::Value::BLOB(
                                    reinterpret_cast<duckdb::const_data_ptr_t>(bin->value->data()),
                                    bin->value->size());
                            }

                            // Date
                            case Type::DATE32:
                                return duckdb::Value::DATE(duckdb::date_t(
                                    std::static_pointer_cast<Date32Scalar>(scalar)->value));

                            // Timestamp
                            case Type::TIMESTAMP: {
                                auto ts = std::static_pointer_cast<TimestampScalar>(scalar);
                                auto ts_type = std::static_pointer_cast<TimestampType>(scalar->type);
                                switch (ts_type->unit()) {
                                    case TimeUnit::SECOND:
                                        return duckdb::Value::TIMESTAMPSEC(
                                            duckdb::timestamp_sec_t(ts->value));
                                    case TimeUnit::MILLI:
                                        return duckdb::Value::TIMESTAMPMS(
                                            duckdb::timestamp_ms_t(ts->value));
                                    case TimeUnit::MICRO:
                                        return duckdb::Value::TIMESTAMP(
                                            duckdb::timestamp_t(ts->value));
                                    case TimeUnit::NANO:
                                        return duckdb::Value::TIMESTAMPNS(
                                            duckdb::timestamp_ns_t(ts->value));
                                }
                                // All TimeUnit enum values are covered above; this is
                                // unreachable but kept for compiler safety.
                                ARROW_LOG(WARNING) << "Unknown timestamp unit for parameter; falling back to string conversion";
                                return duckdb::Value(scalar->ToString());
                            }

                            // Fallback: use ToString() and let DuckDB attempt implicit conversion.
                            // This handles LIST, STRUCT, MAP, and future Arrow types that don't
                            // have a direct DuckDB Value constructor yet.
                            default:
                                ARROW_LOG(WARNING) << "Unsupported Arrow type for parameter binding: "
                                                   << scalar->type->ToString()
                                                   << "; falling back to string conversion";
                                return duckdb::Value(scalar->ToString());
                        }
                    }

                    ParameterizedQuery PrepareQueryForGetTables(const GetTables &command) {
                        std::stringstream table_query;
                        duckdb::vector<duckdb::Value> params;
                        int param_idx = 1;

                        table_query
                                << "SELECT table_catalog as catalog_name, table_schema as db_schema_name, table_name, "
                                   "table_type FROM information_schema.tables where 1=1";

                        if (command.catalog.has_value()) {
                            table_query << " and table_catalog = $" << param_idx++;
                            params.push_back(duckdb::Value(command.catalog.value()));
                        } else {
                            table_query << " and table_catalog = CURRENT_DATABASE()";
                        }

                        if (command.db_schema_filter_pattern.has_value()) {
                            table_query << " and table_schema LIKE $" << param_idx++;
                            params.push_back(duckdb::Value(command.db_schema_filter_pattern.value()));
                        }

                        if (command.table_name_filter_pattern.has_value()) {
                            table_query << " and table_name LIKE $" << param_idx++;
                            params.push_back(duckdb::Value(command.table_name_filter_pattern.value()));
                        }

                        if (!command.table_types.empty()) {
                            table_query << " and table_type IN (";
                            for (size_t i = 0; i < command.table_types.size(); i++) {
                                if (i > 0) table_query << ",";
                                table_query << "$" << param_idx++;
                                params.push_back(duckdb::Value(command.table_types[i]));
                            }
                            table_query << ")";
                        }

                        table_query << " order by table_name";
                        return {table_query.str(), std::move(params)};
                    }

                    // Read parameter values from a Flight stream into a local vector.
                    // Decoupled from statement mutation to allow lock-protected assignment.
                    // Only a single parameter row is supported across the entire stream;
                    // multi-row batches or multiple single-row batches are rejected.
                    arrow::Result<duckdb::vector<duckdb::Value>>
                    ReadParametersFromStream(FlightMessageReader *reader) {
                        duckdb::vector<duckdb::Value> params;
                        bool has_row = false;
                        while (true) {
                            ARROW_ASSIGN_OR_RAISE(FlightStreamChunk chunk, reader->Next())
                            const std::shared_ptr<RecordBatch> &record_batch = chunk.data;
                            if (record_batch == nullptr) break;

                            const int64_t num_rows = record_batch->num_rows();
                            const int &num_columns = record_batch->num_columns();

                            if (num_rows > 1 || (num_rows == 1 && has_row)) {
                                return Status::Invalid(
                                    "Parameter binding supports only a single row of parameters "
                                    "across the entire stream");
                            }

                            if (num_rows == 1) {
                                has_row = true;
                                for (int column_index = 0; column_index < num_columns; ++column_index) {
                                    const std::shared_ptr<Array> &column = record_batch->column(column_index);
                                    ARROW_ASSIGN_OR_RAISE(std::shared_ptr<Scalar> scalar, column->GetScalar(0))
                                    params.push_back(ArrowScalarToDuckDBValue(scalar));
                                }
                            }
                        }

                        return params;
                    }

                    arrow::Result<std::unique_ptr<FlightDataStream>> DoGetDuckDBQuery(
                            std::shared_ptr<duckdb::Connection> db, const std::string &query,
                            const std::shared_ptr<Schema> &schema) {
                        std::shared_ptr<DuckDBStatement> statement;

                        ARROW_ASSIGN_OR_RAISE(statement, DuckDBStatement::Create(db, query))

                        std::shared_ptr<DuckDBStatementBatchReader> reader;
                        ARROW_ASSIGN_OR_RAISE(reader, DuckDBStatementBatchReader::Create(statement, schema))

                        return std::make_unique<RecordBatchStream>(reader);
                    }

                    arrow::Result<std::unique_ptr<FlightDataStream>> DoGetDuckDBQuery(
                            std::shared_ptr<duckdb::Connection> db, const ParameterizedQuery &pq,
                            const std::shared_ptr<Schema> &schema) {
                        std::shared_ptr<DuckDBStatement> statement;

                        ARROW_ASSIGN_OR_RAISE(statement, DuckDBStatement::Create(db, pq.sql))
                        statement->bind_parameters = pq.params;

                        std::shared_ptr<DuckDBStatementBatchReader> reader;
                        ARROW_ASSIGN_OR_RAISE(reader, DuckDBStatementBatchReader::Create(statement, schema))

                        return std::make_unique<RecordBatchStream>(reader);
                    }

                    arrow::Result<std::unique_ptr<FlightInfo>> GetFlightInfoForCommand(
                            const FlightDescriptor &descriptor, const std::shared_ptr<Schema> &schema) {
                        std::vector<FlightEndpoint> endpoints{FlightEndpoint{{descriptor.cmd},
                                                                             {}, std::nullopt, ""}};
                        ARROW_ASSIGN_OR_RAISE(auto result,
                                              FlightInfo::Make(*schema, descriptor, endpoints, -1, -1))

                        return std::make_unique<FlightInfo>(result);
                    }

                    std::string GetForeignKeysBaseQuery() {
                        return R"(SELECT * FROM (SELECT database_name                                                                         AS pk_catalog_name,
       schema_name                                                                           AS pk_schema_name,
       regexp_replace(constraint_text, '^FOREIGN KEY \(.*\) REFERENCES (.*)\(.*\)$', '\1')   AS pk_table_name,
       regexp_replace(constraint_text, '^FOREIGN KEY \(.*\) REFERENCES (.*)\((.*)\)$', '\2') AS pk_column_name,
       database_name                                                                         AS fk_catalog_name,
       schema_name                                                                           AS fk_schema_name,
       table_name                                                                            AS fk_table_name,
       UNNEST(constraint_column_names)                                                       AS fk_column_name,
       UNNEST(constraint_column_indexes)                                                     AS key_sequence,
       'fk_' || fk_table_name || '_to_' || pk_table_name
         || CASE WHEN COUNT(*) OVER (PARTITION BY pk_table_name
                                                , fk_table_name
                                    ) > 1
                    THEN '_' ||
                       DENSE_RANK() OVER (PARTITION BY pk_table_name
                                                     , fk_table_name
                                          ORDER BY  constraint_column_names ASC
                                         )
                 ELSE ''
            END                                                                              AS fk_key_name,
       'pk_' || pk_table_name                                                                AS pk_key_name,
       1                                                                                     AS update_rule, /* DuckDB only supports RESTRICT */
       1                                                                                     AS delete_rule /* DuckDB only supports RESTRICT */
FROM duckdb_constraints()
WHERE constraint_type = 'FOREIGN KEY') WHERE )";
                    }

                    ParameterizedQuery PrepareQueryForGetImportedKeys(const TableRef &table_ref) {
                        std::stringstream query;
                        duckdb::vector<duckdb::Value> params;
                        int param_idx = 1;

                        query << GetForeignKeysBaseQuery();
                        query << "fk_table_name = $" << param_idx++;
                        params.push_back(duckdb::Value(table_ref.table));

                        if (table_ref.catalog.has_value()) {
                            query << " AND fk_catalog_name = $" << param_idx++;
                            params.push_back(duckdb::Value(table_ref.catalog.value()));
                        } else {
                            query << " AND fk_catalog_name = CURRENT_DATABASE()";
                        }
                        if (table_ref.db_schema.has_value()) {
                            query << " AND fk_schema_name = $" << param_idx++;
                            params.push_back(duckdb::Value(table_ref.db_schema.value()));
                        }
                        query << " ORDER BY pk_catalog_name, pk_schema_name, pk_table_name, pk_key_name, key_sequence";
                        return {query.str(), std::move(params)};
                    }

                    ParameterizedQuery PrepareQueryForGetExportedKeys(const TableRef &table_ref) {
                        std::stringstream query;
                        duckdb::vector<duckdb::Value> params;
                        int param_idx = 1;

                        query << GetForeignKeysBaseQuery();
                        query << "pk_table_name = $" << param_idx++;
                        params.push_back(duckdb::Value(table_ref.table));

                        if (table_ref.catalog.has_value()) {
                            query << " AND pk_catalog_name = $" << param_idx++;
                            params.push_back(duckdb::Value(table_ref.catalog.value()));
                        } else {
                            query << " AND pk_catalog_name = CURRENT_DATABASE()";
                        }
                        if (table_ref.db_schema.has_value()) {
                            query << " AND pk_schema_name = $" << param_idx++;
                            params.push_back(duckdb::Value(table_ref.db_schema.value()));
                        }
                        query << " ORDER BY pk_catalog_name, pk_schema_name, pk_table_name, pk_key_name, key_sequence";
                        return {query.str(), std::move(params)};
                    }

                    ParameterizedQuery PrepareQueryForGetCrossReference(const GetCrossReference &command) {
                        std::stringstream query;
                        duckdb::vector<duckdb::Value> params;
                        int param_idx = 1;

                        query << GetForeignKeysBaseQuery();

                        // PK table filter
                        query << "pk_table_name = $" << param_idx++;
                        params.push_back(duckdb::Value(command.pk_table_ref.table));
                        if (command.pk_table_ref.catalog.has_value()) {
                            query << " AND pk_catalog_name = $" << param_idx++;
                            params.push_back(duckdb::Value(command.pk_table_ref.catalog.value()));
                        } else {
                            query << " AND pk_catalog_name = CURRENT_DATABASE()";
                        }
                        if (command.pk_table_ref.db_schema.has_value()) {
                            query << " AND pk_schema_name = $" << param_idx++;
                            params.push_back(duckdb::Value(command.pk_table_ref.db_schema.value()));
                        }

                        // FK table filter
                        query << " AND fk_table_name = $" << param_idx++;
                        params.push_back(duckdb::Value(command.fk_table_ref.table));
                        if (command.fk_table_ref.catalog.has_value()) {
                            query << " AND fk_catalog_name = $" << param_idx++;
                            params.push_back(duckdb::Value(command.fk_table_ref.catalog.value()));
                        } else {
                            query << " AND fk_catalog_name = CURRENT_DATABASE()";
                        }
                        if (command.fk_table_ref.db_schema.has_value()) {
                            query << " AND fk_schema_name = $" << param_idx++;
                            params.push_back(duckdb::Value(command.fk_table_ref.db_schema.value()));
                        }

                        query << " ORDER BY pk_catalog_name, pk_schema_name, pk_table_name, pk_key_name, key_sequence";
                        return {query.str(), std::move(params)};
                    }

                    // RAII guard: sets done_flag on scope exit unless dismissed.
                    // Covers early-return paths before ownership transfers to the reader.
                    struct QueryDoneGuard {
                        std::shared_ptr<std::atomic<bool>> flag;
                        bool dismissed = false;
                        ~QueryDoneGuard() {
                            if (flag && !dismissed) flag->store(true, std::memory_order_relaxed);
                        }
                        void dismiss() { dismissed = true; }
                    };

                    // ----- Query Timeout Watchdog (single thread, priority queue) -----
                    class QueryTimeoutWatchdog {
                        struct TimeoutEntry {
                            std::chrono::steady_clock::time_point deadline;
                            // Keep only a weak reference so completed fast queries
                            // can release per-request connections immediately.
                            std::weak_ptr<duckdb::Connection> connection;
                            std::shared_ptr<std::atomic<bool>> done_flag;
                            bool operator>(const TimeoutEntry &other) const {
                                return deadline > other.deadline;
                            }
                        };

                        std::priority_queue<TimeoutEntry, std::vector<TimeoutEntry>,
                                            std::greater<TimeoutEntry>> queue_;
                        std::mutex mutex_;
                        std::condition_variable cv_;
                        std::thread worker_;
                        std::atomic<bool> shutdown_{false};
                        static constexpr size_t kCompactionMinSize = 1000;
                        static constexpr int kCompactionIntervalSeconds = 30;
                        std::chrono::steady_clock::time_point last_compaction_{};

                        // Rebuild the queue without already-completed entries to bound memory.
                        // Rate-limited to avoid O(n log n) rebuilds on every wake. Mutex held.
                        void CompactQueue() {
                            std::vector<TimeoutEntry> active;
                            while (!queue_.empty()) {
                                auto entry = std::move(const_cast<TimeoutEntry&>(queue_.top()));
                                queue_.pop();
                                if (!entry.done_flag->load(std::memory_order_relaxed)) {
                                    active.push_back(std::move(entry));
                                }
                            }
                            for (auto &e : active) {
                                queue_.push(std::move(e));
                            }
                            last_compaction_ = std::chrono::steady_clock::now();
                        }

                        void Run() {
                            std::unique_lock<std::mutex> lock(mutex_);
                            while (!shutdown_.load(std::memory_order_relaxed)) {
                                if (queue_.empty()) {
                                    cv_.wait(lock, [this]() {
                                        return shutdown_.load(std::memory_order_relaxed) || !queue_.empty();
                                    });
                                    continue;
                                }

                                auto next_deadline = queue_.top().deadline;
                                cv_.wait_until(lock, next_deadline);

                                if (shutdown_.load(std::memory_order_relaxed)) break;

                                auto now = std::chrono::steady_clock::now();
                                while (!queue_.empty() && queue_.top().deadline <= now) {
                                    auto entry = queue_.top();
                                    queue_.pop();
                                    if (!entry.done_flag->load(std::memory_order_relaxed)) {
                                        if (auto conn = entry.connection.lock()) {
                                            lock.unlock();
                                            ARROW_LOG(WARNING) << "Query timeout exceeded, interrupting";
                                            conn->Interrupt();
                                            lock.lock();
                                        }
                                    }
                                }

                                // Rate-limited compaction: only when queue is large AND
                                // enough time has passed since last compaction
                                if (queue_.size() > kCompactionMinSize) {
                                    auto since_last = std::chrono::duration_cast<std::chrono::seconds>(
                                        now - last_compaction_).count();
                                    if (since_last >= kCompactionIntervalSeconds) {
                                        CompactQueue();
                                    }
                                }
                            }
                        }

                    public:
                        QueryTimeoutWatchdog() : worker_([this]() { Run(); }) {}

                        ~QueryTimeoutWatchdog() {
                            shutdown_.store(true, std::memory_order_relaxed);
                            cv_.notify_one();
                            if (worker_.joinable()) worker_.join();
                        }

                        void Schedule(std::shared_ptr<duckdb::Connection> conn,
                                      int timeout_seconds,
                                      std::shared_ptr<std::atomic<bool>> done_flag) {
                            {
                                std::lock_guard<std::mutex> lock(mutex_);
                                queue_.push({std::chrono::steady_clock::now()
                                                 + std::chrono::seconds(timeout_seconds),
                                             std::move(conn), std::move(done_flag)});
                            }
                            cv_.notify_one();
                        }
                    };

                    // ----- FlightDataStream wrapper that holds a transaction lock -----
                    class TransactionLockedStream : public FlightDataStream {
                        std::unique_ptr<FlightDataStream> inner_;
                        std::unique_lock<std::mutex> lock_;
                    public:
                        TransactionLockedStream(std::unique_ptr<FlightDataStream> inner,
                                                std::unique_lock<std::mutex> lock)
                            : inner_(std::move(inner)), lock_(std::move(lock)) {}

                        std::shared_ptr<Schema> schema() override { return inner_->schema(); }
                        arrow::Result<FlightPayload> GetSchemaPayload() override {
                            return inner_->GetSchemaPayload();
                        }
                        arrow::Result<FlightPayload> Next() override { return inner_->Next(); }
                    };

                }  // namespace

                class DuckDBFlightSqlServer::Impl {
                private:
                    std::shared_ptr<duckdb::DuckDB> db_instance_;
                    std::shared_ptr<duckdb::Connection> db_conn_;
                    bool print_queries_;
                    int query_timeout_;

                    // --- Resource limits ---
                    static constexpr size_t kMaxPreparedStatements = 10000;
                    static constexpr size_t kMaxOpenTransactions = 10000;
                    static constexpr int kDefaultPreparedStatementTTLSeconds = 1800;  // 30 min
                    static constexpr int kTransactionTTLSeconds = 30;
                    static constexpr int kCleanupIntervalSeconds = 5;
                    int prepared_statement_ttl_seconds_;

                    // --- Prepared statements ---
                    struct PreparedStatementEntry {
                        std::shared_ptr<DuckDBStatement> statement;
                        std::string transaction_id;
                        std::chrono::steady_clock::time_point last_used;
                    };
                    std::map<std::string, PreparedStatementEntry> prepared_statements_;
                    std::mutex prepared_statements_mutex_;

                    // --- Transactions with per-transaction serialization ---
                    struct TransactionEntry {
                        std::shared_ptr<duckdb::Connection> connection;
                        std::mutex mutex;  // Per-transaction serialization (DuckDB Connection is not thread-safe)
                        std::chrono::steady_clock::time_point last_used;
                    };
                    std::unordered_map<std::string, std::shared_ptr<TransactionEntry>> open_transactions_;
                    std::mutex transactions_mutex_;

                    // --- LockedConnection: holds transaction lock for its lifetime ---
                    struct LockedConnection {
                        std::shared_ptr<duckdb::Connection> connection;
                        std::unique_lock<std::mutex> lock;  // Empty for non-transactional
                    };

                    // --- Query timeout watchdog ---
                    QueryTimeoutWatchdog timeout_watchdog_;

                    // --- Background resource cleanup ---
                    std::thread cleanup_thread_;
                    std::atomic<bool> shutdown_{false};

                    arrow::Result<std::shared_ptr<DuckDBStatement>> GetStatementByHandle(
                            const std::string &handle) {
                        std::scoped_lock guard(prepared_statements_mutex_);
                        auto search = prepared_statements_.find(handle);
                        if (search == prepared_statements_.end()) {
                            return Status::KeyError("Prepared statement not found");
                        }
                        search->second.last_used = std::chrono::steady_clock::now();
                        return search->second.statement;
                    }

                    // Returns a LockedConnection. For transactional requests, the
                    // per-transaction mutex is locked and must be held for the
                    // entire operation (including streaming).
                    arrow::Result<LockedConnection>
                    GetConnection(const std::string &transaction_id) {
                        if (transaction_id.empty()) {
                            return LockedConnection{CreateConnection(), {}};
                        }

                        std::shared_ptr<TransactionEntry> entry;
                        {
                            std::scoped_lock guard(transactions_mutex_);
                            auto it = open_transactions_.find(transaction_id);
                            if (it == open_transactions_.end()) {
                                return Status::KeyError("Unknown transaction ID: ", transaction_id);
                            }
                            entry = it->second;
                        }
                        // Lock per-transaction mutex outside the global lock to avoid deadlock
                        std::unique_lock<std::mutex> txn_lock(entry->mutex);
                        entry->last_used = std::chrono::steady_clock::now();
                        ARROW_LOG(INFO) << "Using connection for transaction " << transaction_id;
                        return LockedConnection{entry->connection, std::move(txn_lock)};
                    }

                    // Create a Ticket that combines a query and a transaction ID.
                    arrow::Result<Ticket> EncodeTransactionQuery(const std::string &query,
                                                                 const std::string &transaction_id) {
                        std::string transaction_query = transaction_id;
                        transaction_query += ':';
                        transaction_query += query;
                        ARROW_ASSIGN_OR_RAISE(auto ticket_string,
                                              CreateStatementQueryTicket(transaction_query))
                        return Ticket{std::move(ticket_string)};
                    }

                    arrow::Result<std::pair<std::string, std::string>> DecodeTransactionQuery(
                            const std::string &ticket) {
                        auto divider = ticket.find(':');
                        if (divider == std::string::npos) {
                            return Status::Invalid("Malformed ticket");
                        }
                        std::string transaction_id = ticket.substr(0, divider);
                        std::string query = ticket.substr(divider + 1);
                        return std::make_pair(std::move(query), std::move(transaction_id));
                    }

                    void InvalidatePreparedStatementsForTransaction(const std::string &transaction_id) {
                        std::scoped_lock guard(prepared_statements_mutex_);
                        for (auto it = prepared_statements_.begin(); it != prepared_statements_.end(); ) {
                            if (it->second.transaction_id == transaction_id) {
                                ARROW_LOG(INFO) << "Invalidating prepared statement "
                                                << it->first << " (transaction ended: "
                                                << transaction_id << ")";
                                it = prepared_statements_.erase(it);
                            } else {
                                ++it;
                            }
                        }
                    }

                    void CleanupExpiredResources() {
                        auto now = std::chrono::steady_clock::now();
                        // Cleanup expired prepared statements
                        {
                            std::scoped_lock guard(prepared_statements_mutex_);
                            for (auto it = prepared_statements_.begin(); it != prepared_statements_.end(); ) {
                                auto age = std::chrono::duration_cast<std::chrono::seconds>(now - it->second.last_used);
                                if (age.count() >= prepared_statement_ttl_seconds_) {
                                    ARROW_LOG(INFO) << "Expiring idle prepared statement: " << it->first;
                                    it = prepared_statements_.erase(it);
                                } else {
                                    ++it;
                                }
                            }
                        }
                        // Cleanup expired transactions — two-phase to avoid holding
                        // the global lock during ROLLBACK SQL execution.
                        // Phase 1: Collect expired entries under global lock
                        std::vector<std::pair<std::string, std::shared_ptr<TransactionEntry>>> expired_txns;
                        {
                            std::scoped_lock guard(transactions_mutex_);
                            for (auto it = open_transactions_.begin(); it != open_transactions_.end(); ) {
                                auto &entry = it->second;
                                std::unique_lock<std::mutex> txn_lock(entry->mutex, std::try_to_lock);
                                if (txn_lock.owns_lock()) {
                                    // P1-2 fix: read last_used under entry->mutex (same lock as writer)
                                    auto age = std::chrono::duration_cast<std::chrono::seconds>(
                                        now - entry->last_used);
                                    if (age.count() >= kTransactionTTLSeconds) {
                                        expired_txns.emplace_back(it->first, std::move(entry));
                                        it = open_transactions_.erase(it);
                                    } else {
                                        ++it;
                                    }
                                } else {
                                    ++it;  // In use, skip
                                }
                            }
                        }
                        // Phase 2: Rollback and invalidate outside global lock.
                        // Lock order: entry->mutex first, then prepared_statements_mutex_
                        // (matches CreatePreparedStatement's lock order).
                        for (auto &[id, entry] : expired_txns) {
                            std::unique_lock<std::mutex> txn_lock(entry->mutex);
                            InvalidatePreparedStatementsForTransaction(id);
                            ARROW_LOG(WARNING) << "Expiring idle transaction: " << id;
                            (void)ExecuteSql(entry->connection, "ROLLBACK");
                        }
                    }

                public:
                    explicit Impl(
                            std::shared_ptr<duckdb::DuckDB> db_instance,
                            std::shared_ptr<duckdb::Connection> db_connection,
                            const bool &print_queries,
                            const int &query_timeout = 0
                    ) : db_instance_(std::move(db_instance)), db_conn_(std::move(db_connection)),
                        print_queries_(print_queries), query_timeout_(query_timeout),
                        prepared_statement_ttl_seconds_(kDefaultPreparedStatementTTLSeconds) {
                        // Allow override via environment variable (useful for testing)
                        if (auto env = std::getenv("PREPARED_STATEMENT_TTL_SECONDS")) {
                            try {
                                int val = std::stoi(env);
                                if (val > 0) {
                                    prepared_statement_ttl_seconds_ = val;
                                    ARROW_LOG(INFO) << "Prepared statement TTL set to "
                                                    << prepared_statement_ttl_seconds_ << "s (from env)";
                                } else {
                                    ARROW_LOG(WARNING) << "PREPARED_STATEMENT_TTL_SECONDS must be positive, using default ("
                                                       << kDefaultPreparedStatementTTLSeconds << "s)";
                                }
                            } catch (...) {
                                ARROW_LOG(WARNING) << "Invalid PREPARED_STATEMENT_TTL_SECONDS, using default";
                            }
                        }
                        // Start background cleanup thread
                        cleanup_thread_ = std::thread([this]() {
                            while (!shutdown_.load(std::memory_order_relaxed)) {
                                for (int i = 0; i < kCleanupIntervalSeconds * 10 &&
                                     !shutdown_.load(std::memory_order_relaxed); ++i) {
                                    std::this_thread::sleep_for(std::chrono::milliseconds(100));
                                }
                                if (!shutdown_.load(std::memory_order_relaxed)) {
                                    CleanupExpiredResources();
                                }
                            }
                        });
                    }

                    ~Impl() {
                        shutdown_.store(true, std::memory_order_relaxed);
                        if (cleanup_thread_.joinable()) cleanup_thread_.join();
                        // Rollback all open transactions on shutdown
                        for (auto &[id, entry] : open_transactions_) {
                            std::unique_lock<std::mutex> lock(entry->mutex, std::try_to_lock);
                            if (lock.owns_lock()) {
                                (void)ExecuteSql(entry->connection, "ROLLBACK");
                            }
                        }
                    }

                    std::string GenerateRandomString(int length = 16) const {
                        const char charset[] = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
                        const int charsetLength = sizeof(charset) - 1;

                        std::random_device rd; // Create a random device to seed the generator
                        std::mt19937 gen(rd()); // Create a Mersenne Twister generator
                        std::uniform_int_distribution<> dis(0, charsetLength -
                                                               1); // Create a uniform distribution over the character set

                        std::string randomString;
                        for (int i = 0; i < length; i++) {
                            randomString += charset[dis(gen)];
                        }

                        return randomString;
                    }

                    arrow::Result<std::unique_ptr<FlightInfo>> GetFlightInfoStatement(
                            const ServerCallContext &context, const StatementQuery &command,
                            const FlightDescriptor &descriptor) {
                        const std::string &query = command.query;

                        if (print_queries_) {
                            ARROW_LOG(INFO) << "Client executing query: " << query;
                        }

                        ARROW_ASSIGN_OR_RAISE(auto lc, GetConnection(command.transaction_id))

                        std::shared_ptr<Schema> schema;
                        auto statement_result = DuckDBStatement::Create(lc.connection, query);
                        if (statement_result.ok()) {
                            ARROW_ASSIGN_OR_RAISE(schema, statement_result.ValueUnsafe()->GetSchema())
                        } else {
                            // Prepare failed (e.g. multi-statement, PIVOT) — return empty schema.
                            // Client can still call DoGetStatement which will use Query() fallback.
                            schema = arrow::schema({});
                        }

                        ARROW_ASSIGN_OR_RAISE(auto ticket,
                                              EncodeTransactionQuery(query, command.transaction_id))
                        std::vector<FlightEndpoint> endpoints{FlightEndpoint{std::move(ticket), {}, std::nullopt, ""}};
                        ARROW_ASSIGN_OR_RAISE(auto result,
                                              FlightInfo::Make(*schema, descriptor, endpoints, -1, -1))
                        return std::make_unique<FlightInfo>(result);
                    }

                    arrow::Result<std::unique_ptr<FlightDataStream>> DoGetStatement(
                            const ServerCallContext &context, const StatementQueryTicket &command) {
                        ARROW_ASSIGN_OR_RAISE(auto pair, DecodeTransactionQuery(command.statement_handle))
                        const std::string &sql = pair.first;
                        const std::string transaction_id = pair.second;
                        ARROW_ASSIGN_OR_RAISE(auto lc, GetConnection(transaction_id))

                        auto query_done = std::make_shared<std::atomic<bool>>(false);
                        QueryDoneGuard done_guard{query_done};
                        if (query_timeout_ > 0) {
                            timeout_watchdog_.Schedule(lc.connection, query_timeout_, query_done);
                        }

                        std::shared_ptr<DuckDBStatement> statement;
                        auto prepare_result = DuckDBStatement::Create(lc.connection, sql);
                        if (prepare_result.ok()) {
                            statement = std::move(prepare_result).ValueUnsafe();
                        } else {
                            ARROW_ASSIGN_OR_RAISE(statement, DuckDBStatement::CreateDirectQuery(lc.connection, sql))
                        }

                        ARROW_ASSIGN_OR_RAISE(auto reader, DuckDBStatementBatchReader::Create(statement))
                        reader->SetQueryDone(query_done);
                        done_guard.dismiss();

                        auto stream = std::make_unique<RecordBatchStream>(reader);
                        // Hold transaction lock for the stream's lifetime
                        if (lc.lock.owns_lock()) {
                            return std::make_unique<TransactionLockedStream>(
                                std::move(stream), std::move(lc.lock));
                        }
                        return stream;
                    }

                    arrow::Result<std::unique_ptr<FlightInfo>> GetFlightInfoCatalogs(
                            const ServerCallContext &context, const FlightDescriptor &descriptor) {
                        return GetFlightInfoForCommand(descriptor, SqlSchema::GetCatalogsSchema());
                    }

                    arrow::Result<std::unique_ptr<FlightDataStream>> DoGetCatalogs(
                            const ServerCallContext &context) {
                        std::string query = "SELECT DISTINCT catalog_name FROM information_schema.schemata ORDER BY catalog_name";

                        return DoGetDuckDBQuery(CreateConnection(), query, SqlSchema::GetCatalogsSchema());
                    }

                    //create a thread safe local connection
                    [[nodiscard]] std::shared_ptr<duckdb::Connection> CreateConnection() const {
                        ARROW_LOG(INFO) << "Creating new connection";
                        auto db_conn = std::make_shared<duckdb::Connection>(
                                *db_instance_);
                        return db_conn;
                    }

                    arrow::Result<std::unique_ptr<FlightInfo>> GetFlightInfoSchemas(
                            const ServerCallContext &context, const GetDbSchemas &command,
                            const FlightDescriptor &descriptor) {
                        return GetFlightInfoForCommand(descriptor, SqlSchema::GetDbSchemasSchema());
                    }

                    arrow::Result<std::unique_ptr<FlightDataStream>> DoGetDbSchemas(
                            const ServerCallContext &context, const GetDbSchemas &command) {
                        std::stringstream query;
                        duckdb::vector<duckdb::Value> params;
                        int param_idx = 1;

                        query << "SELECT catalog_name, schema_name AS db_schema_name FROM information_schema.schemata WHERE 1 = 1";

                        if (command.catalog.has_value()) {
                            query << " AND catalog_name = $" << param_idx++;
                            params.push_back(duckdb::Value(command.catalog.value()));
                        } else {
                            query << " AND catalog_name = CURRENT_DATABASE()";
                        }
                        if (command.db_schema_filter_pattern.has_value()) {
                            query << " AND schema_name LIKE $" << param_idx++;
                            params.push_back(duckdb::Value(command.db_schema_filter_pattern.value()));
                        }
                        query << " ORDER BY catalog_name, db_schema_name";

                        ParameterizedQuery pq{query.str(), std::move(params)};
                        return DoGetDuckDBQuery(CreateConnection(), pq, SqlSchema::GetDbSchemasSchema());
                    }

                    arrow::Result<ActionCreatePreparedStatementResult> CreatePreparedStatement(
                            const ServerCallContext &context,
                            const ActionCreatePreparedStatementRequest &request) {
                        std::shared_ptr<DuckDBStatement> statement;
                        ARROW_ASSIGN_OR_RAISE(auto lc, GetConnection(request.transaction_id));
                        ARROW_LOG(INFO) << "Creating prepared statement: " << request.query;
                        ARROW_ASSIGN_OR_RAISE(statement, DuckDBStatement::Create(lc.connection, request.query))
                        const std::string handle = GenerateRandomString();
                        {
                            std::lock_guard<std::mutex> guard(prepared_statements_mutex_);
                            if (prepared_statements_.size() >= kMaxPreparedStatements) {
                                return Status::Invalid("Too many prepared statements (max: ",
                                                       kMaxPreparedStatements, ")");
                            }
                            prepared_statements_[handle] = {statement, request.transaction_id,
                                                            std::chrono::steady_clock::now()};
                        }

                        ARROW_ASSIGN_OR_RAISE(auto dataset_schema, statement->GetSchema())

                        std::shared_ptr<duckdb::PreparedStatement> stmt = statement->GetDuckDBStmt();
                        auto expected_types = stmt->GetExpectedParameterTypes();
                        const id_t parameter_count = expected_types.size();
                        FieldVector parameter_fields;
                        parameter_fields.reserve(parameter_count);

                        for (id_t i = 0; i < parameter_count; i++) {
                            std::string parameter_idx_str = std::to_string(i + 1);
                            std::string parameter_name = std::string("parameter_") + parameter_idx_str;
                            auto it = expected_types.find(parameter_idx_str);
                            if (it != expected_types.end()) {
                                auto parameter_arrow_type = GetDataTypeFromDuckDbType(it->second);
                                parameter_fields.push_back(field(parameter_name, parameter_arrow_type));
                            } else {
                                parameter_fields.push_back(field(parameter_name, null()));
                            }
                        }

                        const std::shared_ptr<Schema> &parameter_schema = arrow::schema(parameter_fields);

                        ActionCreatePreparedStatementResult result{.dataset_schema = dataset_schema,
                                .parameter_schema = parameter_schema,
                                .prepared_statement_handle = handle};

                        if (print_queries_) {
                            ARROW_LOG(INFO) << "Client running SQL command: " << request.query;
                        }

                        return result;
                    }

                    Status ClosePreparedStatement(const ServerCallContext &context,
                                                  const ActionClosePreparedStatementRequest &request) {
                        std::scoped_lock guard(prepared_statements_mutex_);
                        const std::string &prepared_statement_handle = request.prepared_statement_handle;

                        if (auto search = prepared_statements_.find(prepared_statement_handle); search !=
                                                                                                prepared_statements_.end()) {
                            prepared_statements_.erase(prepared_statement_handle);
                        } else {
                            return Status::Invalid("Prepared statement not found");
                        }

                        return Status::OK();
                    }

                    arrow::Result<std::unique_ptr<FlightInfo>> GetFlightInfoPreparedStatement(
                            const ServerCallContext &context, const PreparedStatementQuery &command,
                            const FlightDescriptor &descriptor) {
                        std::shared_ptr<DuckDBStatement> statement;
                        {
                            std::scoped_lock guard(prepared_statements_mutex_);
                            const std::string &prepared_statement_handle = command.prepared_statement_handle;
                            auto search = prepared_statements_.find(prepared_statement_handle);
                            if (search == prepared_statements_.end()) {
                                return Status::Invalid("Prepared statement not found");
                            }
                            search->second.last_used = std::chrono::steady_clock::now();
                            statement = search->second.statement;
                        }

                        ARROW_ASSIGN_OR_RAISE(auto schema, statement->GetSchema())

                        return GetFlightInfoForCommand(descriptor, schema);
                    }

                    arrow::Result<std::unique_ptr<FlightDataStream>> DoGetPreparedStatement(
                            const ServerCallContext &context, const PreparedStatementQuery &command) {
                        // Clone SQL, parameters, and transaction context under lock (C05).
                        std::string sql;
                        duckdb::vector<duckdb::Value> params;
                        std::string txn_id;
                        {
                            std::scoped_lock guard(prepared_statements_mutex_);
                            const std::string &prepared_statement_handle = command.prepared_statement_handle;
                            auto search = prepared_statements_.find(prepared_statement_handle);
                            if (search == prepared_statements_.end()) {
                                return Status::Invalid("Prepared statement not found");
                            }
                            auto &entry = search->second;
                            sql = entry.statement->GetDuckDBStmt()->query;
                            params = entry.statement->bind_parameters;
                            txn_id = entry.transaction_id;
                            entry.last_used = std::chrono::steady_clock::now();
                        }

                        ARROW_ASSIGN_OR_RAISE(auto lc, GetConnection(txn_id));

                        auto query_done = std::make_shared<std::atomic<bool>>(false);
                        QueryDoneGuard done_guard{query_done};
                        if (query_timeout_ > 0) {
                            timeout_watchdog_.Schedule(lc.connection, query_timeout_, query_done);
                        }

                        ARROW_ASSIGN_OR_RAISE(auto statement, DuckDBStatement::Create(lc.connection, sql))
                        statement->bind_parameters = std::move(params);

                        ARROW_ASSIGN_OR_RAISE(auto reader, DuckDBStatementBatchReader::Create(statement))
                        reader->SetQueryDone(query_done);
                        done_guard.dismiss();

                        auto stream = std::make_unique<RecordBatchStream>(reader);
                        if (lc.lock.owns_lock()) {
                            return std::make_unique<TransactionLockedStream>(
                                std::move(stream), std::move(lc.lock));
                        }
                        return stream;
                    }

                    Status DoPutPreparedStatementQuery(const ServerCallContext &context,
                                                       const PreparedStatementQuery &command,
                                                       FlightMessageReader *reader,
                                                       FlightMetadataWriter *writer) {
                        const std::string &prepared_statement_handle = command.prepared_statement_handle;

                        // Read parameters from client stream without holding any lock
                        ARROW_ASSIGN_OR_RAISE(auto params, ReadParametersFromStream(reader));

                        // Assign parameters under lock to prevent concurrent write races
                        {
                            std::scoped_lock guard(prepared_statements_mutex_);
                            auto search = prepared_statements_.find(prepared_statement_handle);
                            if (search == prepared_statements_.end()) {
                                return Status::KeyError("Prepared statement not found");
                            }
                            search->second.statement->bind_parameters = std::move(params);
                            search->second.last_used = std::chrono::steady_clock::now();
                        }

                        return Status::OK();
                    }

                    arrow::Result<int64_t> DoPutPreparedStatementUpdate(
                            const ServerCallContext &context, const PreparedStatementUpdate &command,
                            FlightMessageReader *reader) {
                        const std::string &prepared_statement_handle = command.prepared_statement_handle;

                        // Read parameters from client stream without holding any lock
                        ARROW_ASSIGN_OR_RAISE(auto params, ReadParametersFromStream(reader));

                        // Clone SQL and transaction context under lock, then execute
                        // on a fresh statement to avoid concurrent mutation (C05 pattern).
                        std::string sql;
                        std::string txn_id;
                        {
                            std::scoped_lock guard(prepared_statements_mutex_);
                            auto search = prepared_statements_.find(prepared_statement_handle);
                            if (search == prepared_statements_.end()) {
                                return Status::KeyError("Prepared statement not found");
                            }
                            auto &entry = search->second;
                            sql = entry.statement->GetDuckDBStmt()->query;
                            txn_id = entry.transaction_id;
                            entry.last_used = std::chrono::steady_clock::now();
                        }

                        ARROW_ASSIGN_OR_RAISE(auto lc, GetConnection(txn_id));

                        auto query_done = std::make_shared<std::atomic<bool>>(false);
                        QueryDoneGuard done_guard{query_done};
                        if (query_timeout_ > 0) {
                            timeout_watchdog_.Schedule(lc.connection, query_timeout_, query_done);
                        }

                        ARROW_ASSIGN_OR_RAISE(auto statement, DuckDBStatement::Create(lc.connection, sql))
                        statement->bind_parameters = std::move(params);

                        return statement->ExecuteUpdate();
                    }

                    arrow::Result<std::unique_ptr<FlightDataStream>> DoGetTables(
                            const ServerCallContext &context, const GetTables &command) {
                        auto pq = PrepareQueryForGetTables(command);
                        std::shared_ptr<DuckDBStatement> statement;
                        ARROW_ASSIGN_OR_RAISE(statement, DuckDBStatement::Create(CreateConnection(), pq.sql))
                        statement->bind_parameters = pq.params;

                        ARROW_ASSIGN_OR_RAISE(auto reader, DuckDBStatementBatchReader::Create(
                                statement, SqlSchema::GetTablesSchema()))

                        if (command.include_schema) {
                            auto table_schema_reader =
                                    std::make_shared<DuckDBTablesWithSchemaBatchReader>(reader, pq.sql, CreateConnection());
                            return std::make_unique<RecordBatchStream>(table_schema_reader);
                        } else {
                            return std::make_unique<RecordBatchStream>(reader);
                        }
                    }

                    arrow::Result<int64_t> DoPutCommandStatementUpdate(const ServerCallContext &context,
                                                                       const StatementUpdate &command) {
                        const std::string &sql = command.query;

                        if (print_queries_) {
                            ARROW_LOG(INFO) << "Client executing update: " << sql;
                        }

                        ARROW_ASSIGN_OR_RAISE(auto lc, GetConnection(command.transaction_id))

                        auto query_done = std::make_shared<std::atomic<bool>>(false);
                        QueryDoneGuard done_guard{query_done};
                        if (query_timeout_ > 0) {
                            timeout_watchdog_.Schedule(lc.connection, query_timeout_, query_done);
                        }

                        ARROW_ASSIGN_OR_RAISE(auto statement, DuckDBStatement::Create(lc.connection, sql))
                        return statement->ExecuteUpdate();
                    }

                    arrow::Result<std::unique_ptr<FlightInfo>> GetFlightInfoTables(
                            const ServerCallContext &context, const GetTables &command,
                            const FlightDescriptor &descriptor) {
                        std::vector<FlightEndpoint> endpoints{FlightEndpoint{{descriptor.cmd},
                                                                             {}, std::nullopt, ""}};

                        bool include_schema = command.include_schema;

                        ARROW_ASSIGN_OR_RAISE(
                                auto result,
                                FlightInfo::Make(include_schema ? *SqlSchema::GetTablesSchemaWithIncludedSchema()
                                                                : *SqlSchema::GetTablesSchema(),
                                                 descriptor, endpoints, -1, -1))

                        return std::make_unique<FlightInfo>(result);
                    }

                    arrow::Result<std::unique_ptr<FlightInfo>> GetFlightInfoTableTypes(
                            const ServerCallContext &context, const FlightDescriptor &descriptor) {
                        return GetFlightInfoForCommand(descriptor, SqlSchema::GetTableTypesSchema());
                    }

                    arrow::Result<std::unique_ptr<FlightDataStream>> DoGetTableTypes(
                            const ServerCallContext &context) {
                        std::string query = "SELECT DISTINCT table_type FROM information_schema.tables";

                        return DoGetDuckDBQuery(CreateConnection(), query, SqlSchema::GetTableTypesSchema());
                    }

                    arrow::Result<std::unique_ptr<FlightInfo>> GetFlightInfoPrimaryKeys(
                            const ServerCallContext &context, const GetPrimaryKeys &command,
                            const FlightDescriptor &descriptor) {
                        return GetFlightInfoForCommand(descriptor, SqlSchema::GetPrimaryKeysSchema());
                    }

                    arrow::Result<std::unique_ptr<FlightDataStream>> DoGetPrimaryKeys(
                            const ServerCallContext &context, const GetPrimaryKeys &command) {
                        std::stringstream table_query;
                        duckdb::vector<duckdb::Value> params;
                        int param_idx = 1;

                        table_query << "SELECT database_name AS catalog_name\n"
                                       "     , schema_name\n"
                                       "     , table_name\n"
                                       "     , column_name\n"
                                       "     , column_index + 1 AS key_sequence\n"
                                       "     , 'pk_' || table_name AS key_name\n"
                                       "   FROM (SELECT dc.*\n"
                                       "              , UNNEST(dc.constraint_column_indexes) AS column_index\n"
                                       "              , UNNEST(dc.constraint_column_names) AS column_name\n"
                                       "           FROM duckdb_constraints() AS dc\n"
                                       "          WHERE constraint_type = 'PRIMARY KEY'\n"
                                       "        ) WHERE 1 = 1";

                        const TableRef &table_ref = command.table_ref;
                        if (table_ref.catalog.has_value()) {
                            table_query << " AND catalog_name = $" << param_idx++;
                            params.push_back(duckdb::Value(table_ref.catalog.value()));
                        } else {
                            table_query << " AND catalog_name = CURRENT_DATABASE()";
                        }

                        if (table_ref.db_schema.has_value()) {
                            table_query << " AND schema_name LIKE $" << param_idx++;
                            params.push_back(duckdb::Value(table_ref.db_schema.value()));
                        }

                        table_query << " AND table_name LIKE $" << param_idx++;
                        params.push_back(duckdb::Value(table_ref.table));

                        ParameterizedQuery pq{table_query.str(), std::move(params)};
                        return DoGetDuckDBQuery(CreateConnection(), pq, SqlSchema::GetPrimaryKeysSchema());
                    }

                    arrow::Result<std::unique_ptr<FlightInfo>> GetFlightInfoImportedKeys(
                            const ServerCallContext &context, const GetImportedKeys &command,
                            const FlightDescriptor &descriptor) {
                        return GetFlightInfoForCommand(descriptor, SqlSchema::GetImportedKeysSchema());
                    }

                    arrow::Result<std::unique_ptr<FlightDataStream>> DoGetImportedKeys(
                            const ServerCallContext &context, const GetImportedKeys &command) {
                        auto pq = PrepareQueryForGetImportedKeys(command.table_ref);
                        return DoGetDuckDBQuery(CreateConnection(), pq, SqlSchema::GetImportedKeysSchema());
                    }

                    arrow::Result<std::unique_ptr<FlightInfo>> GetFlightInfoExportedKeys(
                            const ServerCallContext &context, const GetExportedKeys &command,
                            const FlightDescriptor &descriptor) {
                        return GetFlightInfoForCommand(descriptor, SqlSchema::GetExportedKeysSchema());
                    }

                    arrow::Result<std::unique_ptr<FlightDataStream>> DoGetExportedKeys(
                            const ServerCallContext &context, const GetExportedKeys &command) {
                        auto pq = PrepareQueryForGetExportedKeys(command.table_ref);
                        return DoGetDuckDBQuery(CreateConnection(), pq, SqlSchema::GetExportedKeysSchema());
                    }

                    arrow::Result<std::unique_ptr<FlightInfo>> GetFlightInfoCrossReference(
                            const ServerCallContext &context, const GetCrossReference &command,
                            const FlightDescriptor &descriptor) {
                        return GetFlightInfoForCommand(descriptor, SqlSchema::GetCrossReferenceSchema());
                    }

                    arrow::Result<std::unique_ptr<FlightDataStream>> DoGetCrossReference(
                            const ServerCallContext &context, const GetCrossReference &command) {
                        auto pq = PrepareQueryForGetCrossReference(command);
                        return DoGetDuckDBQuery(CreateConnection(), pq, SqlSchema::GetCrossReferenceSchema());
                    }

                    arrow::Result<ActionBeginTransactionResult> BeginTransaction(
                            const ServerCallContext &context, const ActionBeginTransactionRequest &request) {
                        std::string handle = GenerateRandomString();
                        auto new_db = std::make_shared<duckdb::Connection>(
                                *db_instance_);
                        ARROW_RETURN_NOT_OK(ExecuteSql(new_db, "BEGIN TRANSACTION"));

                        auto entry = std::make_shared<TransactionEntry>();
                        entry->connection = std::move(new_db);
                        entry->last_used = std::chrono::steady_clock::now();

                        std::scoped_lock guard(transactions_mutex_);
                        if (open_transactions_.size() >= kMaxOpenTransactions) {
                            // Rollback the just-opened transaction before rejecting
                            (void)ExecuteSql(entry->connection, "ROLLBACK");
                            return Status::Invalid("Too many open transactions (max: ",
                                                   kMaxOpenTransactions, ")");
                        }
                        open_transactions_[handle] = std::move(entry);
                        return ActionBeginTransactionResult{std::move(handle)};
                    }

                    Status EndTransaction(const ServerCallContext &context,
                                          const ActionEndTransactionRequest &request) {
                        std::shared_ptr<TransactionEntry> entry;
                        {
                            std::scoped_lock guard(transactions_mutex_);
                            auto it = open_transactions_.find(request.transaction_id);
                            if (it == open_transactions_.end()) {
                                return Status::KeyError("Unknown transaction ID: ", request.transaction_id);
                            }
                            entry = it->second;
                            open_transactions_.erase(it);
                        }
                        // Lock per-transaction mutex to wait for any in-flight operations.
                        // Must acquire txn lock BEFORE prepared_statements_mutex_ to match
                        // the lock order in CreatePreparedStatement (which holds txn lock
                        // via GetConnection, then acquires prepared_statements_mutex_).
                        std::unique_lock<std::mutex> txn_lock(entry->mutex);
                        // Invalidate prepared statements bound to this transaction
                        // (safe: txn already removed from open_transactions_, so no new
                        // statements can be created against it via GetConnection).
                        InvalidatePreparedStatementsForTransaction(request.transaction_id);
                        Status status;
                        if (request.action == ActionEndTransactionRequest::kCommit) {
                            status = ExecuteSql(entry->connection, "COMMIT");
                        } else {
                            status = ExecuteSql(entry->connection, "ROLLBACK");
                        }
                        return status;
                    }

                    Status ExecuteSql(const std::string &sql) {
                        auto conn = std::make_shared<duckdb::Connection>(*db_instance_);
                        return ExecuteSql(conn, sql);
                    }

                    Status ExecuteSql(std::shared_ptr<duckdb::Connection> db_conn, const std::string &sql) {
                        if (std::unique_ptr<duckdb::MaterializedQueryResult> result = db_conn->Query(
                                    sql); result->HasError()) {
                            return Status::Invalid(result->GetError());
                        }
                        return Status::OK();
                    }
                };

                DuckDBFlightSqlServer::DuckDBFlightSqlServer(std::shared_ptr<Impl> impl)
                        : impl_(std::move(impl)) {}

                arrow::Result<std::shared_ptr<DuckDBFlightSqlServer>> DuckDBFlightSqlServer::Create(
                        const std::string &path,
                        const duckdb::DBConfig &config,
                        const bool &print_queries,
                        const bool &read_only,
                        const int &query_timeout
                ) {
                    ARROW_LOG(INFO) << "DuckDB version: " << duckdb_library_version();

                    std::shared_ptr<duckdb::DuckDB> db;
                    std::shared_ptr<duckdb::Connection> con;

                    duckdb::DBConfig db_config;
                    db_config.options = config.options;
                    if (read_only) {
                        db_config.options.access_mode = duckdb::AccessMode::READ_ONLY;
                        ARROW_LOG(INFO) << "DuckDB read-only mode enabled";
                    }

                    db = std::make_shared<duckdb::DuckDB>(path, &db_config);
                    con = std::make_shared<duckdb::Connection>(*db);

                    if (query_timeout > 0) {
                        ARROW_LOG(INFO) << "Query timeout set to " << query_timeout << " seconds";
                    }

                    auto impl = std::make_shared<Impl>(db, con, print_queries, query_timeout);
                    std::shared_ptr<DuckDBFlightSqlServer> result(new DuckDBFlightSqlServer(impl));

                    for (const auto &id_to_result: GetSqlInfoResultMap(read_only)) {
                        result->RegisterSqlInfo(id_to_result.first, id_to_result.second);
                    }
                    return result;
                }

                DuckDBFlightSqlServer::~DuckDBFlightSqlServer() = default;

                arrow::Status DuckDBFlightSqlServer::ExecuteSql(const std::string &sql) {
                    return impl_->ExecuteSql(sql);
                }

                arrow::Result<std::unique_ptr<FlightInfo>> DuckDBFlightSqlServer::GetFlightInfoStatement(
                        const ServerCallContext &context, const StatementQuery &command,
                        const FlightDescriptor &descriptor) {
                    return impl_->GetFlightInfoStatement(context, command, descriptor);
                }

                arrow::Result<std::unique_ptr<FlightDataStream>> DuckDBFlightSqlServer::DoGetStatement(
                        const ServerCallContext &context, const StatementQueryTicket &command) {
                    return impl_->DoGetStatement(context, command);
                }

                arrow::Result<std::unique_ptr<FlightInfo>> DuckDBFlightSqlServer::GetFlightInfoCatalogs(
                        const ServerCallContext &context, const FlightDescriptor &descriptor) {
                    return impl_->GetFlightInfoCatalogs(context, descriptor);
                }

                arrow::Result<std::unique_ptr<FlightDataStream>> DuckDBFlightSqlServer::DoGetCatalogs(
                        const ServerCallContext &context) {
                    return impl_->DoGetCatalogs(context);
                }

                arrow::Result<std::unique_ptr<FlightInfo>> DuckDBFlightSqlServer::GetFlightInfoSchemas(
                        const ServerCallContext &context, const GetDbSchemas &command,
                        const FlightDescriptor &descriptor) {
                    return impl_->GetFlightInfoSchemas(context, command, descriptor);
                }

                arrow::Result<std::unique_ptr<FlightDataStream>> DuckDBFlightSqlServer::DoGetDbSchemas(
                        const ServerCallContext &context, const GetDbSchemas &command) {
                    return impl_->DoGetDbSchemas(context, command);
                }

                arrow::Result<std::unique_ptr<FlightInfo>> DuckDBFlightSqlServer::GetFlightInfoTables(
                        const ServerCallContext &context, const GetTables &command,
                        const FlightDescriptor &descriptor) {

                    return impl_->GetFlightInfoTables(context, command, descriptor);
                }

                arrow::Result<std::unique_ptr<FlightDataStream>> DuckDBFlightSqlServer::DoGetTables(
                        const ServerCallContext &context, const GetTables &command) {

                    return impl_->DoGetTables(context, command);
                }

                arrow::Result<std::unique_ptr<FlightInfo>> DuckDBFlightSqlServer::GetFlightInfoTableTypes(
                        const ServerCallContext &context, const FlightDescriptor &descriptor) {
                    return impl_->GetFlightInfoTableTypes(context, descriptor);
                }

                arrow::Result<std::unique_ptr<FlightDataStream>> DuckDBFlightSqlServer::DoGetTableTypes(
                        const ServerCallContext &context) {
                    return impl_->DoGetTableTypes(context);
                }

                arrow::Result<int64_t> DuckDBFlightSqlServer::DoPutCommandStatementUpdate(
                        const ServerCallContext &context, const StatementUpdate &command) {
                    return impl_->DoPutCommandStatementUpdate(context, command);
                }

                arrow::Result<ActionCreatePreparedStatementResult>
                DuckDBFlightSqlServer::CreatePreparedStatement(
                        const ServerCallContext &context,
                        const ActionCreatePreparedStatementRequest &request) {
                    return impl_->CreatePreparedStatement(context, request);
                }

                Status DuckDBFlightSqlServer::ClosePreparedStatement(
                        const ServerCallContext &context,
                        const ActionClosePreparedStatementRequest &request) {
                    return impl_->ClosePreparedStatement(context, request);
                }

                arrow::Result<std::unique_ptr<FlightInfo>>
                DuckDBFlightSqlServer::GetFlightInfoPreparedStatement(
                        const ServerCallContext &context, const PreparedStatementQuery &command,
                        const FlightDescriptor &descriptor) {
                    return impl_->GetFlightInfoPreparedStatement(context, command, descriptor);
                }

                arrow::Result<std::unique_ptr<FlightDataStream>>
                DuckDBFlightSqlServer::DoGetPreparedStatement(const ServerCallContext &context,
                                                              const PreparedStatementQuery &command) {
                    return impl_->DoGetPreparedStatement(context, command);
                }

                Status DuckDBFlightSqlServer::DoPutPreparedStatementQuery(
                        const ServerCallContext &context, const PreparedStatementQuery &command,
                        FlightMessageReader *reader, FlightMetadataWriter *writer) {
                    return impl_->DoPutPreparedStatementQuery(context, command, reader, writer);
                }

                arrow::Result<int64_t> DuckDBFlightSqlServer::DoPutPreparedStatementUpdate(
                        const ServerCallContext &context, const PreparedStatementUpdate &command,
                        FlightMessageReader *reader) {
                    return impl_->DoPutPreparedStatementUpdate(context, command, reader);
                }

                arrow::Result<std::unique_ptr<FlightInfo>>
                DuckDBFlightSqlServer::GetFlightInfoPrimaryKeys(const ServerCallContext &context,
                                                                const GetPrimaryKeys &command,
                                                                const FlightDescriptor &descriptor) {
                    return impl_->GetFlightInfoPrimaryKeys(context, command, descriptor);
                }

                arrow::Result<std::unique_ptr<FlightDataStream>> DuckDBFlightSqlServer::DoGetPrimaryKeys(
                        const ServerCallContext &context, const GetPrimaryKeys &command) {
                    return impl_->DoGetPrimaryKeys(context, command);
                }

                arrow::Result<std::unique_ptr<FlightInfo>>
                DuckDBFlightSqlServer::GetFlightInfoImportedKeys(const ServerCallContext &context,
                                                                 const GetImportedKeys &command,
                                                                 const FlightDescriptor &descriptor) {
                    return impl_->GetFlightInfoImportedKeys(context, command, descriptor);
                }

                arrow::Result<std::unique_ptr<FlightDataStream>> DuckDBFlightSqlServer::DoGetImportedKeys(
                        const ServerCallContext &context, const GetImportedKeys &command) {
                    return impl_->DoGetImportedKeys(context, command);
                }

                arrow::Result<std::unique_ptr<FlightInfo>>
                DuckDBFlightSqlServer::GetFlightInfoExportedKeys(const ServerCallContext &context,
                                                                 const GetExportedKeys &command,
                                                                 const FlightDescriptor &descriptor) {
                    return impl_->GetFlightInfoExportedKeys(context, command, descriptor);
                }

                arrow::Result<std::unique_ptr<FlightDataStream>> DuckDBFlightSqlServer::DoGetExportedKeys(
                        const ServerCallContext &context, const GetExportedKeys &command) {
                    return impl_->DoGetExportedKeys(context, command);
                }

                arrow::Result<std::unique_ptr<FlightInfo>>
                DuckDBFlightSqlServer::GetFlightInfoCrossReference(const ServerCallContext &context,
                                                                   const GetCrossReference &command,
                                                                   const FlightDescriptor &descriptor) {
                    return impl_->GetFlightInfoCrossReference(context, command, descriptor);
                }

                arrow::Result<std::unique_ptr<FlightDataStream>>
                DuckDBFlightSqlServer::DoGetCrossReference(const ServerCallContext &context,
                                                           const GetCrossReference &command) {
                    return impl_->DoGetCrossReference(context, command);
                }

                arrow::Result<ActionBeginTransactionResult> DuckDBFlightSqlServer::BeginTransaction(
                        const ServerCallContext &context, const ActionBeginTransactionRequest &request) {
                    return impl_->BeginTransaction(context, request);
                }

                Status DuckDBFlightSqlServer::EndTransaction(const ServerCallContext &context,
                                                             const ActionEndTransactionRequest &request) {
                    return impl_->EndTransaction(context, request);
                }

            }  // namespace duckdbflight
        }  // namespace sql
    }  // namespace flight
}  // namespace arrow
