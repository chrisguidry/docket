#!/bin/bash
set -e

# Ports passed via environment: CLUSTER_PORT_0 is required, and
# CLUSTER_PORT_1 onward, if set, add more nodes (see start-cluster.sh).
: "${CLUSTER_PORT_0:?CLUSTER_PORT_0 required}"
PORTS=()
i=0
while port_var="CLUSTER_PORT_$i" && [ -n "${!port_var}" ]; do
    PORTS+=("${!port_var}")
    i=$((i + 1))
done

# Generate Redis configs at runtime.  Every node announces 127.0.0.1, which
# a node with no peers would not learn otherwise.
for port in "${PORTS[@]}"; do
    cat > /etc/redis/node-$port.conf << EOF2
port $port
cluster-enabled yes
cluster-config-file /data/nodes-$port.conf
cluster-node-timeout 5000
cluster-announce-ip 127.0.0.1
EOF2
done

# Start all Redis instances
for port in "${PORTS[@]}"; do
    redis-server /etc/redis/node-$port.conf &
done

# Wait for all nodes to be ready
for port in "${PORTS[@]}"; do
    until redis-cli -p $port ping 2>/dev/null; do
        sleep 0.1
    done
done

# Configure and create cluster
export CLUSTER_PORTS="${PORTS[*]}"
exec /start-cluster.sh
