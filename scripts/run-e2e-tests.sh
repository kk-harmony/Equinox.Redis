#!/bin/bash
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
CONTAINER_NAME="equinoctial-redis-standalone"
# Avoid clashing with a system/default Redis on 6379
REDIS_PORT="${REDIS_PORT:-6380}"
REDIS_IMAGE="${REDIS_IMAGE:-docker.io/redis:7-alpine}"
export REDIS_PORT

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

cleanup() {
    log_info "Cleaning up..."
    for name in "$CONTAINER_NAME" equinoctial-redis-test equinoctial-redis; do
        if podman ps -a --format "{{.Names}}" | grep -q "^${name}$"; then
            log_info "Stopping and removing Redis container '$name'..."
            podman stop "$name" 2>/dev/null || true
            podman rm "$name" 2>/dev/null || true
        fi
    done
    log_info "Standalone Redis cleanup done."
}

check_podman() {
    if ! command -v podman &> /dev/null; then
        log_error "Podman is not installed. Please install Podman first."
        exit 1
    fi
    log_info "Podman found: $(podman --version)"
}

check_dotnet() {
    if ! command -v dotnet &> /dev/null; then
        log_error ".NET SDK is not installed. Please install .NET SDK first."
        exit 1
    fi
    log_info ".NET SDK found: $(dotnet --version)"
}

start_redis() {
    # Check if container already exists
    if podman ps --format "{{.Names}}" | grep -q "^${CONTAINER_NAME}$"; then
        log_info "Redis container '$CONTAINER_NAME' is already running on port $REDIS_PORT."
        return 0
    fi

    # Check if container exists but is stopped
    if podman ps -a --format "{{.Names}}" | grep -q "^${CONTAINER_NAME}$"; then
        log_info "Starting existing Redis container..."
        podman start "$CONTAINER_NAME"
    else
        log_info "Creating and starting Redis container on host port $REDIS_PORT..."
        podman run -d \
            --name "$CONTAINER_NAME" \
            -p "${REDIS_PORT}:6379" \
            "$REDIS_IMAGE"
    fi

    # Wait for Redis to be ready
    log_info "Waiting for Redis to be ready..."
    local retries=30
    while [ $retries -gt 0 ]; do
        if podman exec "$CONTAINER_NAME" redis-cli ping 2>/dev/null | grep -q "PONG"; then
            log_info "Redis is ready on localhost:$REDIS_PORT!"
            return 0
        fi
        retries=$((retries - 1))
        sleep 1
    done

    log_error "Redis failed to start within timeout."
    return 1
}

run_tests() {
    log_info "Building and running E2E tests (REDIS_PORT=$REDIS_PORT)..."
    cd "$PROJECT_DIR"

    log_info "Restoring packages..."
    dotnet restore

    log_info "Building solution..."
    dotnet build --no-restore

    log_info "Running tests..."
    REDIS_PORT="$REDIS_PORT" dotnet test tests/Equinoctial.Redis.Tests/Equinoctial.Redis.Tests.csproj \
        --no-build \
        --logger "console;verbosity=normal" \
        --results-directory "$PROJECT_DIR/test-results" \
        --collect:"XPlat Code Coverage"

    local exit_code=$?

    if [ $exit_code -eq 0 ]; then
        log_info "All tests passed!"
    else
        log_error "Some tests failed!"
    fi

    return $exit_code
}

show_help() {
    echo "Usage: $0 [OPTIONS]"
    echo ""
    echo "Run E2E tests for Equinoctial.Redis against a Podman Redis container."
    echo ""
    echo "Options:"
    echo "  -h, --help          Show this help message"
    echo "  -k, --keep          Keep the Redis container running after tests"
    echo "  -c, --cleanup-only  Only cleanup (remove existing container)"
    echo "  -s, --start-only    Only start Redis container (don't run tests)"
    echo ""
    echo "Environment variables:"
    echo "  REDIS_PORT          Host port to expose Redis on (default: 6380)"
    echo "  REDIS_IMAGE         Redis Docker image to use (default: redis:7-alpine)"
    echo ""
    echo "Examples:"
    echo "  $0                  Run tests and cleanup"
    echo "  $0 --keep           Run tests but keep container running"
    echo "  $0 --cleanup-only   Just remove the test container"
    echo "  REDIS_PORT=6390 $0  Run on a different port"
}

# Parse arguments
KEEP_CONTAINER=false
CLEANUP_ONLY=false
START_ONLY=false

while [[ $# -gt 0 ]]; do
    case $1 in
        -h|--help)
            show_help
            exit 0
            ;;
        -k|--keep)
            KEEP_CONTAINER=true
            shift
            ;;
        -c|--cleanup-only)
            CLEANUP_ONLY=true
            shift
            ;;
        -s|--start-only)
            START_ONLY=true
            shift
            ;;
        *)
            log_error "Unknown option: $1"
            show_help
            exit 1
            ;;
    esac
done

# Main execution
main() {
    echo "=============================================="
    echo "  Equinoctial.Redis E2E Test Runner"
    echo "=============================================="
    echo ""

    # Cleanup only mode
    if [ "$CLEANUP_ONLY" = true ]; then
        cleanup
        exit 0
    fi

    # Check prerequisites
    check_podman
    check_dotnet
    echo ""

    # Start Redis
    if ! start_redis; then
        log_error "Failed to start Redis container."
        cleanup
        exit 1
    fi
    echo ""

    # Start only mode
    if [ "$START_ONLY" = true ]; then
        log_info "Redis container is running. Container name: $CONTAINER_NAME"
        log_info "Connect with: redis-cli -h localhost -p $REDIS_PORT"
        exit 0
    fi

    # Run tests
    local test_exit_code=0
    if ! run_tests; then
        test_exit_code=1
    fi
    echo ""

    # Cleanup unless --keep flag is set
    if [ "$KEEP_CONTAINER" = false ]; then
        cleanup
    else
        log_info "Keeping Redis container running (use --cleanup-only to remove later)"
    fi

    exit $test_exit_code
}

# Set up trap for cleanup on script exit (Ctrl+C, etc.)
trap 'echo ""; log_warn "Interrupted. Cleaning up..."; cleanup; exit 130' INT TERM

main
