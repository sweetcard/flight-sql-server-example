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

#pragma once

#include <duckdb.hpp>

#include <memory>
#include <string>

#include <arrow/flight/sql/column_metadata.h>
#include <arrow/type_fwd.h>

namespace arrow {
namespace flight {
namespace sql {
namespace duckdbflight {

std::shared_ptr<DataType> GetDataTypeFromDuckDbType(
        const duckdb::LogicalType duckdb_type
);

/// \brief Create an object ColumnMetadata using the column type and
///        table name.
/// \param column_type  The DuckDB type.
/// \param table        The table name.
/// \return             A Column Metadata object.
ColumnMetadata GetColumnMetadata(int column_type, const char* table);

class DuckDBStatement {
 public:
  /// \brief Creates a duckdb statement via Prepare().
  /// \param[in] con       duckdb connection instance.
  /// \param[in] sql       SQL statement.
  /// \return              A DuckDBStatement object.
  static arrow::Result<std::shared_ptr<DuckDBStatement>> Create(std::shared_ptr<duckdb::Connection> con,
                                                                const std::string& sql);

  /// \brief Creates a statement by directly executing via Query() (fallback for multi-statement/PIVOT).
  /// \param[in] con       duckdb connection instance.
  /// \param[in] sql       SQL statement.
  /// \return              A DuckDBStatement with query already executed.
  static arrow::Result<std::shared_ptr<DuckDBStatement>> CreateDirectQuery(
      std::shared_ptr<duckdb::Connection> con, const std::string& sql);

  ~DuckDBStatement();

  /// \brief Creates an Arrow Schema based on the results of this statement.
  /// \return              The resulting Schema.
  arrow::Result<std::shared_ptr<Schema>> GetSchema() const;

  arrow::Result<int> Execute();
  arrow::Result<std::shared_ptr<RecordBatch>> FetchResult();

  std::shared_ptr<duckdb::PreparedStatement> GetDuckDBStmt() const;

  /// \brief Returns the underlying DuckDB connection.
  std::shared_ptr<duckdb::Connection> GetConnection() const { return con_; }

  /// \brief Executes an UPDATE, INSERT or DELETE statement.
  /// \return              The number of rows changed by execution.
  arrow::Result<int64_t> ExecuteUpdate();

  /// \brief Returns true if this statement was created via CreateDirectQuery().
  bool IsDirectQuery() const { return is_direct_query_; }

  duckdb::vector<duckdb::Value> bind_parameters;

private:
  std::shared_ptr<duckdb::Connection> con_;
  std::shared_ptr<duckdb::PreparedStatement> stmt_;
  duckdb::unique_ptr<duckdb::QueryResult> query_result_;
  bool is_direct_query_ = false;

  DuckDBStatement(
    std::shared_ptr<duckdb::Connection> con,
    std::shared_ptr<duckdb::PreparedStatement> stmt) {
    con_ = con;
    stmt_ = stmt;
  }

  // Constructor for direct query mode (no prepared statement)
  explicit DuckDBStatement(
    std::shared_ptr<duckdb::Connection> con) {
    con_ = con;
    is_direct_query_ = true;
  }
};

}  // namespace duckdbflight
}  // namespace sql
}  // namespace flight
}  // namespace arrow
