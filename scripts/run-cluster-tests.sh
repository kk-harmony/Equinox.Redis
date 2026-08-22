#!/bin/bash

# ==============================================
# Redis Cluster E2E Test Runner
# ==============================================

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
REDIS_PORT="${REDIS_PORT:-6380}"
export REDIS_PORT

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

echo "=============================================="
echo "  Equinoctial.Redis Cluster Test Runner"
echo "=============================================="
echo ""

# Check prerequisites
if ! command -v podman &> /dev/null; then
    log_error "Podman is not installed"
    exit 1
fi

if ! command -v dotnet &> /dev/null; then
    log_error ".NET SDK is not installed"
    exit 1
fi

log_info "Podman found: $(podman --version)"
log_info ".NET SDK found: $(dotnet --version)"
echo ""

# Start Redis cluster
log_info "Starting Redis cluster..."
"$SCRIPT_DIR/setup-redis-cluster.sh" start

echo ""
log_info "Waiting for cluster to stabilize..."
sleep 3

# Build and run tests
log_info "Building solution..."
cd "$PROJECT_DIR"
dotnet build --no-restore

log_info "Running cluster tests..."
REDIS_PORT="$REDIS_PORT" dotnet test --no-build --filter "Category=Cluster" --logger "console;verbosity=detailed"

# Cleanup
echo ""
log_info "Cleaning up..."
"$SCRIPT_DIR/setup-redis-cluster.sh" stop

echo ""
log_info "All tests completed!"
