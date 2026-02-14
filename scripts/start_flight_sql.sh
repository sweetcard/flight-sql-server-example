#!/bin/bash

set -e

SCRIPT_DIR=$(dirname "${0}")
TLS_DIR=${SCRIPT_DIR}/../tls

L_DATABASE_BACKEND=${1:-${DATABASE_BACKEND:-"duckdb"}}
L_DATABASE_FILENAME=${2:-${DATABASE_FILENAME:-"data/TPC-H-small.duckdb"}}
L_TLS_ENABLED=${3:-${TLS_ENABLED:-"1"}}
L_PRINT_QUERIES=${4:-${PRINT_QUERIES:-"1"}}

# Auto-backup database before starting server
if [ "${L_DATABASE_BACKEND}" = "duckdb" ]; then
  source "${SCRIPT_DIR}/backup_database.sh" "${L_DATABASE_FILENAME}"
fi

TLS_ARG=""
if [ "${L_TLS_ENABLED}" == "1" ]
then
  pushd "${TLS_DIR}"
  if [ ! -f ./cert0.pem ]
  then
     echo -n "Generating TLS certs...\n"
     ./gen-certs.sh
  fi
  TLS_ARG="--tls tls/cert0.pem tls/cert0.key"
  popd
fi

# Setup the print_queries option
PRINT_QUERIES_FLAG=""
if [ "${L_PRINT_QUERIES}" == "1" ]
then
  PRINT_QUERIES_FLAG="--print-queries"
fi

# Setup readonly option
READONLY_FLAG=""
if [ "${READONLY:-0}" == "1" ]
then
  READONLY_FLAG="--readonly"
fi

# Setup query timeout option
QUERY_TIMEOUT_FLAG=""
if [ -n "${QUERY_TIMEOUT}" ] && [ "${QUERY_TIMEOUT}" != "0" ]
then
  QUERY_TIMEOUT_FLAG="--query-timeout=${QUERY_TIMEOUT}"
fi

# Setup log level option
LOG_LEVEL_FLAG=""
if [ -n "${LOG_LEVEL}" ]
then
  LOG_LEVEL_FLAG="--log-level=${LOG_LEVEL}"
fi

exec flight_sql_server --backend="${L_DATABASE_BACKEND}" --database-filename="${L_DATABASE_FILENAME}" ${TLS_ARG} ${PRINT_QUERIES_FLAG} ${READONLY_FLAG} ${QUERY_TIMEOUT_FLAG} ${LOG_LEVEL_FLAG}
