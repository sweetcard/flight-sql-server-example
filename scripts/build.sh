#!/bin/bash

set -e

SCRIPT_DIR=$(dirname "${0}")
VERSION=$(cat "${SCRIPT_DIR}/../VERSION" | tr -d '[:space:]')

cd "${SCRIPT_DIR}/.."
docker buildx build --builder localbuilder --platform "linux/arm64" \
        -f Dockerfile-stage \
        --build-arg DUCKDB_VERSION="${VERSION}" \
        --push -t 192.168.0.216:8080/rockettable/feibiao-sc-engine:${VERSION} .
