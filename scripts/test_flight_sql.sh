#!/bin/bash
set -e

SCRIPT_DIR=$(dirname ${0})
TLS_DIR=${SCRIPT_DIR}/../tls

# Set a dummy password for the test...
export FLIGHT_PASSWORD="testing123"

# Start the Flight SQL Server - in the background...
${SCRIPT_DIR}/start_flight_sql.sh &

# Set a timeout limit for waiting
timeout_limit=300
elapsed_time=0
interval=1  # seconds
started="0"

# Check if the process is running
while [ $elapsed_time -lt $timeout_limit ]; do
    # Check if the process is running
    if pgrep "flight_sql" > /dev/null; then
        echo "Flight SQL Server process started successfully!"
        started="1"
        # Sleep for a few more seconds...
        sleep 10
        break
    fi

    # Wait for a short interval before checking again
    sleep $interval
    elapsed_time=$((elapsed_time + interval))
done

# If the process didn't start within the timeout, exit
if [ "${started}" != "1" ]; then
    echo "The Flight SQL Server process did not start within the timeout period. Exiting."
    exit 1
fi

# Run pytest test suite (default server on port 31337)
cd ${SCRIPT_DIR}
python -m pytest tests/ -v --timeout=60 --tb=short -x \
    --ignore=tests/test_readonly.py \
    --ignore=tests/test_query_timeout.py

RC=$?

if [ ${RC} -eq 0 ]; then
    # Run tests that require independent server instances (readonly / timeout)
    # These tests use module-scoped fixtures to start their own servers
    python -m pytest \
        tests/test_readonly.py \
        tests/test_query_timeout.py \
        tests/test_automated_verification.py \
        tests/test_geoarrow.py \
        -v --timeout=120 --tb=short
    RC=$?
fi

# Stop the server...
kill %1 2>/dev/null || true

# Optional: Docker build verification (controlled by env var)
if [ "${TEST_DOCKER_BUILDS:-0}" = "1" ]; then
    ${SCRIPT_DIR}/test_docker_builds.sh
    DOCKER_RC=$?
    if [ ${RC} -eq 0 ]; then
        RC=${DOCKER_RC}
    fi
fi

# Remove temporary TLS cert files
pushd ${TLS_DIR}
rm -f ./*.csr \
      ./*.key \
      ./*.pkcs1 \
      ./*.pem \
      ./*.srl
popd

# Exit with the code of the test run...
exit ${RC}
