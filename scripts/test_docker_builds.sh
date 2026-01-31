#!/bin/bash
set -euo pipefail

# Docker build and runtime verification script
# Tests all Dockerfiles for build success and basic runtime health

SCRIPT_DIR=$(dirname "${0}")
PROJECT_DIR=$(dirname "${SCRIPT_DIR}")

DOCKERFILES=("Dockerfile" "Dockerfile.ci" "Dockerfile-slim.ci" "Dockerfile-stage")
FAILED=0
PASSED=0
SKIPPED=0

echo "=== Docker Build Verification ==="
echo "Project directory: ${PROJECT_DIR}"
echo ""

for df in "${DOCKERFILES[@]}"; do
    if [ ! -f "${PROJECT_DIR}/${df}" ]; then
        echo "⊘ ${df} - not found, skipping"
        SKIPPED=$((SKIPPED + 1))
        continue
    fi

    echo "--- Building ${df} ---"
    TAG="flight-sql-test:$(echo ${df} | tr '.' '-' | tr '/' '-')"

    if docker build -f "${PROJECT_DIR}/${df}" -t "${TAG}" "${PROJECT_DIR}" --progress=plain 2>&1; then
        echo "✓ ${df} build succeeded"

        # Basic runtime verification: start container, wait, query, stop
        CONTAINER_ID=$(docker run -d \
            -e FLIGHT_PASSWORD=testing123 \
            -e DATABASE_FILENAME=data/TPC-H-small.duckdb \
            "${TAG}" 2>/dev/null || true)

        if [ -n "${CONTAINER_ID}" ]; then
            echo "  Container started: ${CONTAINER_ID:0:12}"
            sleep 15

            # Try a basic query via flight_sql_client
            if docker exec "${CONTAINER_ID}" flight_sql_client \
                --host localhost --port 31337 \
                --username flight_username --password testing123 \
                --query "SELECT 1" --use-tls --tls-skip-verify 2>/dev/null; then
                echo "✓ ${df} runtime verification passed"
                PASSED=$((PASSED + 1))
            else
                echo "✗ ${df} runtime verification failed (query failed)"
                FAILED=$((FAILED + 1))
            fi

            docker stop "${CONTAINER_ID}" > /dev/null 2>&1 || true
            docker rm "${CONTAINER_ID}" > /dev/null 2>&1 || true
        else
            echo "✗ ${df} runtime verification failed (container didn't start)"
            FAILED=$((FAILED + 1))
        fi
    else
        echo "✗ ${df} build failed"
        FAILED=$((FAILED + 1))
    fi
    echo ""
done

echo "=== Results ==="
echo "Passed: ${PASSED}"
echo "Failed: ${FAILED}"
echo "Skipped: ${SKIPPED}"

if [ ${FAILED} -gt 0 ]; then
    echo "=== ${FAILED} Docker build(s) failed ==="
    exit 1
fi
echo "=== All Docker builds passed ==="
