#!/bin/bash
# ==============================================
# Full local E2E: standalone + cluster + sentinel
# Boots topologies, runs the entire test suite,
# then tears down (unless --keep).
# ==============================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
REDIS_PORT="${REDIS_PORT:-6380}"
export REDIS_PORT

KEEP=false
SKIP_CLUSTER=false
SKIP_SENTINEL=false

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

log_info() { echo -e "${GREEN}[INFO]${NC} $1"; }
log_warn() { echo -e "${YELLOW}[WARN]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1"; }

usage() {
    cat <<EOF
Usage: $0 [OPTIONS]

Boot Redis topologies and run the full Equinoctial.Redis test suite locally.

Options:
  -k, --keep            Keep containers running after tests
  --skip-cluster        Do not start Redis Cluster
  --skip-sentinel       Do not start Redis Sentinel
  -h, --help            Show this help

Environment:
  REDIS_PORT            Standalone host port (default: 6380)
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        -k|--keep) KEEP=true; shift ;;
        --skip-cluster) SKIP_CLUSTER=true; shift ;;
        --skip-sentinel) SKIP_SENTINEL=true; shift ;;
        -h|--help) usage; exit 0 ;;
        *) log_error "Unknown option: $1"; usage; exit 1 ;;
    esac
done

cleanup() {
    log_info "Tearing down Equinoctial Redis topologies..."
    bash "$SCRIPT_DIR/teardown-equinoctial-redis.sh" || true
}

trap 'log_warn "Interrupted"; cleanup; exit 130' INT TERM

echo "=============================================="
echo "  Equinoctial.Redis Full Local E2E"
echo "=============================================="
echo ""

if ! command -v podman >/dev/null 2>&1; then
    log_error "Podman is required"
    exit 1
fi
if ! command -v dotnet >/dev/null 2>&1; then
    log_error ".NET SDK is required"
    exit 1
fi

log_info "Podman: $(podman --version)"
log_info ".NET:   $(dotnet --version)"
log_info "REDIS_PORT=$REDIS_PORT"
echo ""

# Fresh start so ports/containers are predictable
cleanup
echo ""

log_info "Starting standalone Redis on port $REDIS_PORT..."
bash "$SCRIPT_DIR/run-e2e-tests.sh" --start-only
echo ""

if [[ "$SKIP_CLUSTER" == false ]]; then
    log_info "Starting Redis Cluster..."
    bash "$SCRIPT_DIR/setup-redis-cluster.sh" start
    echo ""
else
    log_warn "Skipping cluster topology"
fi

if [[ "$SKIP_SENTINEL" == false ]]; then
    log_info "Starting Redis Sentinel..."
    bash "$SCRIPT_DIR/setup-redis-sentinel.sh"
    echo ""
else
    log_warn "Skipping sentinel topology"
fi

log_info "Building and running full test suite..."
cd "$PROJECT_DIR"
dotnet restore
dotnet build --no-restore -c Debug
REDIS_PORT="$REDIS_PORT" dotnet test tests/Equinoctial.Redis.Tests/Equinoctial.Redis.Tests.csproj \
    --no-build \
    --logger "console;verbosity=minimal"

TEST_EXIT=$?
echo ""

if [[ "$KEEP" == false ]]; then
    cleanup
else
    log_info "Keeping topologies running (--keep)"
    log_info "  standalone: localhost:$REDIS_PORT"
    log_info "  cluster:    127.0.0.1:17000-17005"
    log_info "  sentinel:   127.0.0.1:26379-26381"
fi

if [[ $TEST_EXIT -eq 0 ]]; then
    log_info "All E2E tests passed"
else
    log_error "E2E tests failed (exit $TEST_EXIT)"
fi

exit $TEST_EXIT
