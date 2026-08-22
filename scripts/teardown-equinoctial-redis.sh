#!/bin/bash
# Tear down all Equinoctial.Redis Podman containers and networks.

set -e

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

log_info() { echo -e "${GREEN}[INFO]${NC} $1"; }
log_warn() { echo -e "${YELLOW}[WARN]${NC} $1"; }

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

log_info "Stopping Equinoctial Redis containers..."
podman ps -a --format "{{.Names}}" | grep -E '^equinoctial-redis' | while read -r name; do
    log_info "  removing $name"
    podman stop "$name" 2>/dev/null || true
    podman rm "$name" 2>/dev/null || true
done

log_info "Removing Equinoctial Redis networks..."
for net in redis-cluster-net redis-sentinel-net; do
    if podman network exists "$net" 2>/dev/null; then
        log_info "  removing network $net"
        podman network rm "$net" 2>/dev/null || true
    fi
done

# Also invoke setup cleanups if present
if [[ -x "$SCRIPT_DIR/setup-redis-cluster.sh" ]]; then
    "$SCRIPT_DIR/setup-redis-cluster.sh" stop 2>/dev/null || true
fi
if [[ -x "$SCRIPT_DIR/setup-redis-sentinel.sh" ]]; then
    "$SCRIPT_DIR/setup-redis-sentinel.sh" cleanup 2>/dev/null || true
fi

log_info "Equinoctial Redis Podman teardown complete."
podman ps -a --format "{{.Names}}" | grep -E '^equinoctial-redis' || log_info "No equinoctial-redis containers remain."
