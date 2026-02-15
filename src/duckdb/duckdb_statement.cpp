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

#include "duckdb_statement.h"

#include <duckdb.h>
#include <duckdb/common/arrow/arrow_converter.hpp>
#include <duckdb/common/arrow/arrow_type_extension.hpp>
#include <iostream>
#include "arrow/util/logging.h"

#include <boost/algorithm/string.hpp>

#include <arrow/flight/sql/column_metadata.h>
#include <arrow/array/array_primitive.h>
#include <arrow/c/bridge.h>
#include "duckdb_server.h"

using duckdb::QueryResult;

namespace arrow {
    namespace flight {
        namespace sql {
            namespace duckdbflight {

                std::shared_ptr<DataType> GetDataTypeFromDuckDbType(
                        const duckdb::LogicalType duckdb_type
                ) {
                    const duckdb::LogicalTypeId column_type_id = duckdb_type.id();
                    switch (column_type_id) {
                        case duckdb::LogicalTypeId::INTEGER:
                            return int32();
                        case duckdb::LogicalTypeId::DECIMAL: {
                            uint8_t width = 0;
                            uint8_t scale = 0;
                            duckdb_type.GetDecimalProperties(width, scale);
                            return decimal128(width, scale);
                        }
                        case duckdb::LogicalTypeId::FLOAT:
                            return float32();
                        case duckdb::LogicalTypeId::DOUBLE:
                            return float64();
                        case duckdb::LogicalTypeId::CHAR:
                        case duckdb::LogicalTypeId::VARCHAR:
                            return utf8();
                        case duckdb::LogicalTypeId::BLOB:
                            return binary();
                        case duckdb::LogicalTypeId::TINYINT:
                            return int8();
                        case duckdb::LogicalTypeId::SMALLINT:
                            return int16();
                        case duckdb::LogicalTypeId::BIGINT:
                            return int64();
                        case duckdb::LogicalTypeId::BOOLEAN:
                            return boolean();
                        case duckdb::LogicalTypeId::DATE:
                            return date32();
                        case duckdb::LogicalTypeId::TIME:
                            return time64(arrow::TimeUnit::MICRO);
                        case duckdb::LogicalTypeId::TIMESTAMP_MS:
                            return timestamp(arrow::TimeUnit::MILLI);
                        case duckdb::LogicalTypeId::TIMESTAMP:
                            return timestamp(arrow::TimeUnit::MICRO);
                        case duckdb::LogicalTypeId::TIMESTAMP_SEC:
                            return timestamp(arrow::TimeUnit::SECOND);
                        case duckdb::LogicalTypeId::TIMESTAMP_NS:
                            return timestamp(arrow::TimeUnit::NANO);
                        case duckdb::LogicalTypeId::INTERVAL:
                            return duration(arrow::TimeUnit::MICRO); // ASSUMING MICRO AS DUCKDB's DOCS DOES NOT SPECIFY
                        case duckdb::LogicalTypeId::UTINYINT:
                            return uint8();
                        case duckdb::LogicalTypeId::USMALLINT:
                            return uint16();
                        case duckdb::LogicalTypeId::UINTEGER:
                            return uint32();
                        case duckdb::LogicalTypeId::UBIGINT:
                            return uint64();
                        case duckdb::LogicalTypeId::TIMESTAMP_TZ:
                            return timestamp(arrow::TimeUnit::MICRO);
                        case duckdb::LogicalTypeId::HUGEINT:
                            return decimal128(38, 0);
                        case duckdb::LogicalTypeId::INVALID:
                        case duckdb::LogicalTypeId::SQLNULL:
                        case duckdb::LogicalTypeId::UNKNOWN:
                        case duckdb::LogicalTypeId::ANY:
                        case duckdb::LogicalTypeId::USER:
                        case duckdb::LogicalTypeId::TIME_TZ:
                            return null();
                        case duckdb::LogicalTypeId::UUID:
                            return utf8();
                        case duckdb::LogicalTypeId::ENUM:
                            return utf8();
                        case duckdb::LogicalTypeId::POINTER:
                        case duckdb::LogicalTypeId::VALIDITY:
                        case duckdb::LogicalTypeId::STRUCT:
                        case duckdb::LogicalTypeId::LIST:
                        case duckdb::LogicalTypeId::MAP:
                        case duckdb::LogicalTypeId::TABLE:
                        default:
                            return null();
                    }
                }

                arrow::Result<std::shared_ptr<DuckDBStatement>> DuckDBStatement::Create(
                        std::shared_ptr<duckdb::Connection> con, const std::string &sql) {

                    std::shared_ptr<duckdb::PreparedStatement> stmt = con->Prepare(sql);

                    if (not stmt->success) {
                        ARROW_LOG(WARNING) << "Can't prepare statement: '" << sql
                                           << "' - Error: " << stmt->error.Message();
                        return Status::Invalid("Failed to prepare statement: " + stmt->error.Message());
                    }

                    std::shared_ptr<DuckDBStatement> result(new DuckDBStatement(con, stmt));

                    return result;
                }

                arrow::Result<std::shared_ptr<DuckDBStatement>> DuckDBStatement::CreateDirectQuery(
                        std::shared_ptr<duckdb::Connection> con, const std::string &sql) {

                    std::shared_ptr<DuckDBStatement> result(new DuckDBStatement(con));
                    result->query_result_ = con->Query(sql);

                    if (result->query_result_->HasError()) {
                        ARROW_LOG(WARNING) << "Can't execute query: '" << sql
                                           << "' - Error: " << result->query_result_->GetError();
                        return Status::Invalid("Failed to execute query: " + result->query_result_->GetError());
                    }

                    return result;
                }

                DuckDBStatement::~DuckDBStatement() {
                }

                arrow::Result<int> DuckDBStatement::Execute() {
                    if (is_direct_query_) {
                        // Already executed in CreateDirectQuery
                        return 0;
                    }
                    query_result_ = stmt_->Execute(bind_parameters);

                    return 0;
                }

                arrow::Result<std::shared_ptr<RecordBatch>> DuckDBStatement::FetchResult() {
                    std::shared_ptr<RecordBatch> record_batch;
                    ArrowArray res_arr;
                    ArrowSchema res_schema;
                    auto res_options = query_result_->client_properties;

                    duckdb::ArrowConverter::ToArrowSchema(&res_schema, query_result_->types, query_result_->names,
                                                          res_options);

                    duckdb::unique_ptr<duckdb::DataChunk> data_chunk;
                    duckdb::ErrorData fetch_error;
                    auto fetch_success = query_result_->TryFetch(data_chunk, fetch_error);
                    if (!fetch_success) {
                        ARROW_RETURN_NOT_OK(arrow::Status::ExecutionError(fetch_error.Message()));
                    }

                    if (data_chunk != nullptr) {
                        duckdb::unordered_map<duckdb::idx_t, const duckdb::shared_ptr<duckdb::ArrowTypeExtensionData>> empty_ext;
                        duckdb::ArrowConverter::ToArrowArray(*data_chunk, &res_arr, res_options, empty_ext);
                        ARROW_ASSIGN_OR_RAISE(record_batch, arrow::ImportRecordBatch(&res_arr, &res_schema));
                    } else if (res_schema.release) {
                        res_schema.release(&res_schema);
                    }

                    return record_batch;
                }

                std::shared_ptr<duckdb::PreparedStatement> DuckDBStatement::GetDuckDBStmt() const {
                    return stmt_;
                }

                arrow::Result<int64_t> DuckDBStatement::ExecuteUpdate() {
                    ARROW_RETURN_NOT_OK(Execute());
                    ARROW_ASSIGN_OR_RAISE(auto batch, FetchResult());
                    if (batch == nullptr) {
                        return 0;
                    }
                    // DuckDB DML returns a single-row batch with a Count column
                    // (e.g., INSERT 5 rows → batch has 1 row with Count=5).
                    // Read the actual affected row count from column 0.
                    if (batch->num_columns() > 0 && batch->num_rows() > 0) {
                        auto col = batch->column(0);
                        if (col->type_id() == arrow::Type::INT64) {
                            auto int_array = std::static_pointer_cast<arrow::Int64Array>(col);
                            return int_array->Value(0);
                        }
                    }
                    return batch->num_rows();
                }

                arrow::Result<std::shared_ptr<Schema>> DuckDBStatement::GetSchema() const {
                    if (is_direct_query_ && query_result_) {
                        // For direct queries, get schema from the query result
                        auto &names = query_result_->names;
                        auto &types = query_result_->types;
                        auto res_options = query_result_->client_properties;

                        ArrowSchema arrow_schema;
                        duckdb::ArrowConverter::ToArrowSchema(&arrow_schema, types, names, res_options);

                        return arrow::ImportSchema(&arrow_schema);
                    }

                    // get the names and types of the result schema
                    auto names = stmt_->GetNames();
                    auto types = stmt_->GetTypes();

                    auto &context = stmt_->context;
                    auto client_properties = context->GetClientProperties();

                    ArrowSchema arrow_schema;
                    duckdb::ArrowConverter::ToArrowSchema(&arrow_schema, types, names, client_properties);

                    auto return_value = arrow::ImportSchema(&arrow_schema);

                    return return_value;
                }

            }  // namespace sqlite
        }  // namespace sql
    }  // namespace flight
}  // namespace arrow
