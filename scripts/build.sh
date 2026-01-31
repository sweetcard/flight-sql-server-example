#!/bin/bash

set -e

SCRIPT_DIR=$(dirname "${0}")

# Load version configuration
source "${SCRIPT_DIR}/../versions.env"

cd "${SCRIPT_DIR}/.."
docker buildx build --builder localbuilder --platform "linux/arm64" \
        -f Dockerfile-stage \
        --build-arg DUCKDB_CLI_VERSION="${DUCKDB_CLI_VERSION}" \
        --push -t 192.168.0.216:8080/rockettable/feibiao-sc-engine:${PROJECT_VERSION} .
