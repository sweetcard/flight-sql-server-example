#!/bin/bash

set -euo pipefail

# ============================================================================
# Docker build script for Flight SQL Server
# ============================================================================

SCRIPT_DIR=$(dirname "${0}")
PROJECT_DIR="${SCRIPT_DIR}/.."

# Load version configuration
source "${PROJECT_DIR}/versions.env"

# Defaults (overridable via environment variables)
REGISTRY="${REGISTRY:-192.168.0.216:8080/rockettable}"
IMAGE_NAME="${IMAGE_NAME:-feibiao-sc-engine}"
IMAGE_TAG="${IMAGE_TAG:-${PROJECT_VERSION}}"
DOCKERFILE="Dockerfile-stage"
BUILDER_NAME="localbuilder"
DRY_RUN=false

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
NC='\033[0m' # No Color

log_info()  { echo -e "${GREEN}[INFO]${NC}  $*"; }
log_warn()  { echo -e "${YELLOW}[WARN]${NC}  $*"; }
log_error() { echo -e "${RED}[ERROR]${NC} $*"; }
log_step()  { echo -e "${CYAN}[STEP]${NC}  $*"; }

# ============================================================================
# Usage
# ============================================================================
usage() {
    cat <<EOF
Usage: $(basename "$0") [MODE] [OPTIONS]

Modes:
  local       Build for current platform only, load into local Docker (--load)
  load        Build for linux/amd64 via buildx, load into local Docker (--load)
  push        Multi-platform linux/amd64,linux/arm64, push to registry (default)

Options:
  -f FILE     Dockerfile to use (default: Dockerfile-stage)
  --dry-run   Print the docker command without executing
  -h, --help  Show this help message

Environment variables:
  REGISTRY    Override registry prefix (default: 192.168.0.216:8080/rockettable)
  IMAGE_NAME  Override image name (default: feibiao-sc-engine)
  IMAGE_TAG   Override image tag (default: \${PROJECT_VERSION} from versions.env)

Note: 'local' mode tags as IMAGE_NAME:TAG only (no registry prefix),
      to avoid overwriting remote multi-arch images with a local single-arch build.

Available Dockerfiles:
  Dockerfile            Standard image (Python, TLS tools, sample data)
  Dockerfile-slim.ci    Slim image (minimal, no Python/samples)
  Dockerfile-stage      Multi-stage build (default)
  Dockerfile.ci         CI build

Examples:
  $(basename "$0")                          # push multi-platform (default)
  $(basename "$0") local                    # build for current platform, load locally
  $(basename "$0") load                     # build linux/amd64, load locally
  $(basename "$0") push                     # push multi-platform
  $(basename "$0") local -f Dockerfile      # local build with standard Dockerfile
  $(basename "$0") push -f Dockerfile.ci    # push using CI Dockerfile
  $(basename "$0") --dry-run push           # show command without executing
  REGISTRY=ghcr.io/myorg IMAGE_NAME=myimage IMAGE_TAG=latest $(basename "$0") push
EOF
}

# ============================================================================
# Argument parsing
# ============================================================================
MODE=""
POSITIONAL_ARGS=()

while [[ $# -gt 0 ]]; do
    case "$1" in
        -h|--help)
            usage
            exit 0
            ;;
        --dry-run)
            DRY_RUN=true
            shift
            ;;
        -f)
            if [[ -z "${2:-}" ]]; then
                log_error "-f requires a Dockerfile argument"
                exit 1
            fi
            DOCKERFILE="$2"
            shift 2
            ;;
        local|load|push)
            if [[ -n "$MODE" ]]; then
                log_error "Multiple modes specified: '$MODE' and '$1'"
                exit 1
            fi
            MODE="$1"
            shift
            ;;
        -*)
            log_error "Unknown option: $1"
            usage
            exit 1
            ;;
        *)
            # Treat positional arg as Dockerfile if it looks like one
            if [[ -f "${PROJECT_DIR}/$1" ]] && [[ "$1" == Dockerfile* ]]; then
                DOCKERFILE="$1"
            else
                log_error "Unknown argument: $1"
                usage
                exit 1
            fi
            shift
            ;;
    esac
done

# Default mode
MODE="${MODE:-push}"

# ============================================================================
# Validate Dockerfile
# ============================================================================
if [[ ! -f "${PROJECT_DIR}/${DOCKERFILE}" ]]; then
    log_error "Dockerfile not found: ${DOCKERFILE}"
    log_info "Available Dockerfiles:"
    for f in "${PROJECT_DIR}"/Dockerfile*; do
        [[ -f "$f" ]] && echo "  $(basename "$f")"
    done
    exit 1
fi

# ============================================================================
# Ensure buildx builder exists (for load/push modes)
# ============================================================================
ensure_builder() {
    if ! docker buildx inspect "${BUILDER_NAME}" &>/dev/null; then
        log_step "Creating buildx builder '${BUILDER_NAME}'..."
        docker buildx create --name "${BUILDER_NAME}" --use
    else
        docker buildx use "${BUILDER_NAME}" 2>/dev/null || true
    fi
}

# ============================================================================
# Build
# ============================================================================
# local mode: tag without registry to avoid overwriting remote multi-arch images
if [[ "${MODE}" == "local" ]]; then
    IMAGE="${IMAGE_NAME}:${IMAGE_TAG}"
else
    IMAGE="${REGISTRY}/${IMAGE_NAME}:${IMAGE_TAG}"
fi

log_info "Mode:       ${MODE}"
log_info "Dockerfile: ${DOCKERFILE}"
log_info "Image:      ${IMAGE}"
log_info "DuckDB CLI: ${DUCKDB_CLI_VERSION}"
echo ""

cd "${PROJECT_DIR}"

BUILD_START=$(date +%s)

case "${MODE}" in
    local)
        log_step "Building for current platform (local docker)..."
        CMD=(
            docker build
            -f "${DOCKERFILE}"
            --build-arg "DUCKDB_CLI_VERSION=${DUCKDB_CLI_VERSION}"
            -t "${IMAGE}"
            .
        )
        ;;
    load)
        ensure_builder
        log_step "Building for linux/amd64 (buildx --load)..."
        CMD=(
            docker buildx build
            --builder "${BUILDER_NAME}"
            --platform "linux/amd64"
            -f "${DOCKERFILE}"
            --build-arg "DUCKDB_CLI_VERSION=${DUCKDB_CLI_VERSION}"
            --load
            -t "${IMAGE}"
            .
        )
        ;;
    push)
        ensure_builder
        log_step "Building for linux/amd64,linux/arm64 (buildx --push)..."
        CMD=(
            docker buildx build
            --builder "${BUILDER_NAME}"
            --platform "linux/amd64,linux/arm64"
            -f "${DOCKERFILE}"
            --build-arg "DUCKDB_CLI_VERSION=${DUCKDB_CLI_VERSION}"
            --push
            -t "${IMAGE}"
            .
        )
        ;;
    *)
        log_error "Unknown mode: ${MODE}"
        usage
        exit 1
        ;;
esac

echo -e "${CYAN}\$ ${CMD[*]}${NC}"
echo ""

if [[ "${DRY_RUN}" == true ]]; then
    log_warn "Dry run — command not executed."
    exit 0
fi

"${CMD[@]}"

BUILD_END=$(date +%s)
ELAPSED=$(( BUILD_END - BUILD_START ))
MINUTES=$(( ELAPSED / 60 ))
SECONDS_REM=$(( ELAPSED % 60 ))

echo ""
log_info "Build completed in ${MINUTES}m ${SECONDS_REM}s"
log_info "Image: ${IMAGE}"
