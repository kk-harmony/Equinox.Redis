#!/bin/bash

# ==============================================
# Redis Cluster Setup Script for Podman (macOS)
# Creates a 6-node cluster (3 masters + 3 replicas)
# Uses port mapping since macOS Podman runs in a VM
# ==============================================

set -e

CLUSTER_NAME="equinoctial-redis-cluster"
NETWORK_NAME="redis-cluster-net"
# High ports so we do not collide with a local standalone Redis
BASE_PORT="${REDIS_CLUSTER_BASE_PORT:-17000}"
NODE_COUNT=6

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

if ! command -v podman &> /dev/null; then
    log_error "Podman is not installed"
    exit 1
fi

log_info "Podman found: $(podman --version)"

cleanup_cluster() {
    log_info "Cleaning up existing cluster..."
    
    for i in $(seq 1 $NODE_COUNT); do
        local container_name="${CLUSTER_NAME}-node-${i}"
        if podman container exists "$container_name" 2>/dev/null; then
            podman stop "$container_name" 2>/dev/null || true
            podman rm "$container_name" 2>/dev/null || true
        fi
    done
    
    if podman network exists "$NETWORK_NAME" 2>/dev/null; then
        podman network rm "$NETWORK_NAME" 2>/dev/null || true
    fi
    
    log_info "Cleanup complete"
}

create_network() {
    log_info "Creating network: $NETWORK_NAME"
    
    if podman network exists "$NETWORK_NAME" 2>/dev/null; then
        log_info "Network already exists"
    else
        podman network create --subnet 172.30.0.0/24 "$NETWORK_NAME"
    fi
}

start_nodes() {
    log_info "Starting $NODE_COUNT Redis nodes..."
    
    for i in $(seq 1 $NODE_COUNT); do
        local port=$((BASE_PORT + i - 1))
        local bus_port=$((port + 10000))
        local container_name="${CLUSTER_NAME}-node-${i}"
        local ip="172.30.0.1${i}"
        
        log_info "Starting node $i on port $port (IP: $ip)..."
        
        podman run -d \
            --name "$container_name" \
            --network "$NETWORK_NAME" \
            --ip "$ip" \
            -p "$port:$port" \
            -p "$bus_port:$bus_port" \
            docker.io/redis:7-alpine \
            redis-server \
            --port "$port" \
            --cluster-enabled yes \
            --cluster-config-file "nodes.conf" \
            --cluster-node-timeout 5000 \
            --appendonly yes \
            --protected-mode no \
            --cluster-announce-ip "$ip" \
            --cluster-announce-port "$port" \
            --cluster-announce-bus-port "$bus_port"
    done
    
    log_info "All nodes started"
}

wait_for_nodes() {
    log_info "Waiting for nodes to be ready..."
    
    for i in $(seq 1 $NODE_COUNT); do
        local port=$((BASE_PORT + i - 1))
        local max_attempts=30
        local attempt=0
        
        while [ $attempt -lt $max_attempts ]; do
            if podman exec "${CLUSTER_NAME}-node-${i}" redis-cli -p "$port" ping 2>/dev/null | grep -q "PONG"; then
                break
            fi
            attempt=$((attempt + 1))
            sleep 0.5
        done
        
        if [ $attempt -eq $max_attempts ]; then
            log_error "Node $i failed to start"
            exit 1
        fi
    done
    
    log_info "All nodes are ready"
}

create_cluster() {
    log_info "Creating cluster..."
    
    local nodes=""
    for i in $(seq 1 $NODE_COUNT); do
        local port=$((BASE_PORT + i - 1))
        local ip="172.30.0.1${i}"
        nodes="$nodes ${ip}:$port"
    done
    
    podman exec "${CLUSTER_NAME}-node-1" redis-cli --cluster create $nodes \
        --cluster-replicas 1 \
        --cluster-yes
    
    log_info "Cluster created successfully"
}

verify_cluster() {
    log_info "Verifying cluster (waiting for stabilization)..."
    sleep 2
    
    local port=$BASE_PORT
    local cluster_info
    local max_attempts=10
    local attempt=0
    
    while [ $attempt -lt $max_attempts ]; do
        cluster_info=$(podman exec "${CLUSTER_NAME}-node-1" redis-cli -p "$port" cluster info)
        if echo "$cluster_info" | grep -q "cluster_state:ok"; then
            break
        fi
        attempt=$((attempt + 1))
        sleep 1
    done
    
    if echo "$cluster_info" | grep -q "cluster_state:ok"; then
        log_info "Cluster is healthy!"
        echo ""
        echo "=========================================="
        echo "Redis Cluster is ready!"
        echo "=========================================="
        echo "Nodes (access via localhost port mapping):"
        for i in $(seq 1 $NODE_COUNT); do
            local p=$((BASE_PORT + i - 1))
            echo "  - 127.0.0.1:$p"
        done
        echo ""
        echo "Connection string:"
        echo "  cluster://127.0.0.1:${BASE_PORT},127.0.0.1:$((BASE_PORT+1)),127.0.0.1:$((BASE_PORT+2))"
        echo "=========================================="
    else
        log_error "Cluster verification failed"
        echo "$cluster_info"
        exit 1
    fi
}

show_status() {
    local port=$BASE_PORT
    echo ""
    echo "Cluster Nodes:"
    podman exec "${CLUSTER_NAME}-node-1" redis-cli -p "$port" cluster nodes
    echo ""
    echo "Cluster Slots:"
    podman exec "${CLUSTER_NAME}-node-1" redis-cli -p "$port" cluster slots
}

case "${1:-}" in
    start)
        cleanup_cluster
        create_network
        start_nodes
        wait_for_nodes
        create_cluster
        verify_cluster
        ;;
    stop)
        cleanup_cluster
        ;;
    status)
        show_status
        ;;
    *)
        echo "Usage: $0 {start|stop|status}"
        echo ""
        echo "Commands:"
        echo "  start   - Start a 6-node Redis cluster"
        echo "  stop    - Stop and remove the cluster"
        echo "  status  - Show cluster status"
        exit 1
        ;;
esac
