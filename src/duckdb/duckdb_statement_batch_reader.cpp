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

#include "duckdb_statement_batch_reader.h"

#include <duckdb.h>

#include <iostream>

#include "arrow/builder.h"
#include <arrow/c/bridge.h>

#include "duckdb_statement.h"

namespace arrow {
namespace flight {
namespace sql {
namespace duckdbflight {

// Batch size for SQLite statement results
static constexpr int kMaxBatchSize = 1024;

DuckDBStatementBatchReader::~DuckDBStatementBatchReader() {
  if (query_done_) query_done_->store(true, std::memory_order_relaxed);
}

std::shared_ptr<Schema> DuckDBStatementBatchReader::schema() const { return schema_; }

DuckDBStatementBatchReader::DuckDBStatementBatchReader(
    std::shared_ptr<DuckDBStatement> statement, std::shared_ptr<Schema> schema)
    : statement_(std::move(statement)),
      schema_(std::move(schema)),
      query_done_(nullptr),
      rc_(DuckDBSuccess),
      already_executed_(false),
      results_read_(false) {}

arrow::Result<std::shared_ptr<DuckDBStatementBatchReader>>
DuckDBStatementBatchReader::Create(const std::shared_ptr<DuckDBStatement>& statement_) {
  ARROW_ASSIGN_OR_RAISE(auto schema, statement_->GetSchema());

  std::shared_ptr<DuckDBStatementBatchReader> result(
      new DuckDBStatementBatchReader(statement_, schema));

  return result;
}

arrow::Result<std::shared_ptr<DuckDBStatementBatchReader>>
DuckDBStatementBatchReader::Create(const std::shared_ptr<DuckDBStatement>& statement,
                                   const std::shared_ptr<Schema>& schema) {
  std::shared_ptr<DuckDBStatementBatchReader> result(
      new DuckDBStatementBatchReader(statement, schema));

  return result;
}

void DuckDBStatementBatchReader::SetQueryDone(
    std::shared_ptr<std::atomic<bool>> flag) {
  query_done_ = std::move(flag);
}

Status DuckDBStatementBatchReader::ReadNext(std::shared_ptr<RecordBatch>* out) {

  if (!already_executed_) {
    if (!statement_->IsDirectQuery()) {
      auto execute_result = statement_->Execute();
      if (!execute_result.ok()) {
        if (query_done_) query_done_->store(true, std::memory_order_relaxed);
        return execute_result.status();
      }
      rc_ = std::move(execute_result).ValueUnsafe();
    }
    already_executed_ = true;
  }

  auto fetch_result = statement_->FetchResult();
  if (!fetch_result.ok()) {
    if (query_done_) query_done_->store(true, std::memory_order_relaxed);
    return fetch_result.status();
  }
  *out = std::move(fetch_result).ValueUnsafe();

  // Signal query done when there are no more results
  if (*out == nullptr) {
    if (query_done_) query_done_->store(true, std::memory_order_relaxed);
  }

  // Re-stamp the batch with the declared schema to ensure field names and
  // nullability flags match what Arrow Flight SQL expects (e.g. for metadata
  // endpoints like GetTables/GetTableTypes where DuckDB's schema from
  // information_schema may differ in nullability or field naming).
  if (*out != nullptr && schema_ != nullptr &&
      !(*out)->schema()->Equals(*schema_, /*check_metadata=*/false)) {
    *out = RecordBatch::Make(schema_, (*out)->num_rows(), (*out)->columns());
  }

  return Status::OK();
}

}  // namespace duckdbflight
}  // namespace sql
}  // namespace flight
}  // namespace arrow
