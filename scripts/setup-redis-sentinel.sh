#!/bin/bash

# ==============================================
# Redis Sentinel Setup Script for Podman (macOS)
# 1 master + 1 replica + 3 sentinels
# ==============================================

set -e

PREFIX="equinoctial-redis-sentinel"
NETWORK_NAME="redis-sentinel-net"
# Dedicated ports (not 6379) so sentinel topology does not clash with standalone E2E Redis
MASTER_PORT="${REDIS_SENTINEL_MASTER_PORT:-16379}"
REPLICA_PORT="${REDIS_SENTINEL_REPLICA_PORT:-16380}"
SENTINEL_BASE="${REDIS_SENTINEL_BASE_PORT:-26379}"
MASTER_NAME="mymaster"
REDIS_IMAGE="${REDIS_IMAGE:-docker.io/redis:7-alpine}"

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

log_info() { echo -e "${GREEN}[INFO]${NC} $1"; }
log_warn() { echo -e "${YELLOW}[WARN]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1"; }

if ! command -v podman &> /dev/null; then
    log_error "Podman is not installed"
    exit 1
fi

cleanup() {
    log_info "Cleaning up sentinel topology..."
    for name in master replica sentinel-1 sentinel-2 sentinel-3; do
        local c="${PREFIX}-${name}"
        if podman container exists "$c" 2>/dev/null; then
            podman stop "$c" 2>/dev/null || true
            podman rm "$c" 2>/dev/null || true
        fi
    done
    if podman network exists "$NETWORK_NAME" 2>/dev/null; then
        podman network rm "$NETWORK_NAME" 2>/dev/null || true
    fi
    log_info "Cleanup complete"
}

if [[ "${1:-}" == "cleanup" ]]; then
    cleanup
    exit 0
fi

cleanup
log_info "Creating network: $NETWORK_NAME"
podman network create --subnet 172.31.0.0/24 "$NETWORK_NAME"

log_info "Starting master on port $MASTER_PORT..."
podman run -d \
    --name "${PREFIX}-master" \
    --net "$NETWORK_NAME" \
    --ip 172.31.0.10 \
    -p "${MASTER_PORT}:6379" \
    "$REDIS_IMAGE" \
    redis-server --port 6379 --appendonly yes

log_info "Starting replica on port $REPLICA_PORT..."
podman run -d \
    --name "${PREFIX}-replica" \
    --net "$NETWORK_NAME" \
    --ip 172.31.0.11 \
    -p "${REPLICA_PORT}:6379" \
    "$REDIS_IMAGE" \
    redis-server --port 6379 --replicaof 172.31.0.10 6379

for i in 1 2 3; do
    local_port=$((SENTINEL_BASE + i - 1))
    ip="172.31.0.2${i}"
    log_info "Starting sentinel $i on port $local_port..."

    # Write sentinel config into the container via sh
    podman run -d \
        --name "${PREFIX}-sentinel-${i}" \
        --net "$NETWORK_NAME" \
        --ip "$ip" \
        -p "${local_port}:26379" \
        "$REDIS_IMAGE" \
        sh -c "echo 'port 26379
sentinel monitor ${MASTER_NAME} 172.31.0.10 6379 2
sentinel down-after-milliseconds ${MASTER_NAME} 2000
sentinel failover-timeout ${MASTER_NAME} 5000
sentinel parallel-syncs ${MASTER_NAME} 1' > /tmp/sentinel.conf && redis-sentinel /tmp/sentinel.conf"
done

log_info "Waiting for sentinel topology to stabilize..."
sleep 5

log_info "Verifying master via sentinel..."
podman exec "${PREFIX}-sentinel-1" redis-cli -p 26379 SENTINEL get-master-addr-by-name "$MASTER_NAME"

cat <<EOF

${GREEN}Sentinel topology ready${NC}

Connection string:
  sentinel://127.0.0.1:${SENTINEL_BASE},127.0.0.1:$((SENTINEL_BASE+1)),127.0.0.1:$((SENTINEL_BASE+2))/${MASTER_NAME}

Address map (container NAT):
  172.31.0.10:6379 -> 127.0.0.1:${MASTER_PORT}
  172.31.0.11:6379 -> 127.0.0.1:${REPLICA_PORT}

Cleanup:
  $0 cleanup

EOF
