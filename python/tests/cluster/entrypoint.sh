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

# Each node keeps its files in a directory of its own under CLUSTER_DIR.
# CLUSTER_BIND, if set, is the only address that the nodes listen on.
CLUSTER_DIR=${CLUSTER_DIR:-/data}

# Generate Redis configs at runtime.  Every node announces 127.0.0.1, which
# a node with no peers would not learn otherwise.  A primary sends a new
# replica its data as soon as the replica asks, instead of waiting five
# seconds for other replicas to ask too, which every cluster with replicas
# would wait out before its tests could start.
for port in "${PORTS[@]}"; do
    mkdir -p "$CLUSTER_DIR/$port"
    cat > "$CLUSTER_DIR/$port/node.conf" << EOF2
port $port
${CLUSTER_BIND:+bind $CLUSTER_BIND}
dir $CLUSTER_DIR/$port
unixsocket $CLUSTER_DIR/$port/socket
cluster-enabled yes
cluster-config-file nodes.conf
cluster-node-timeout 5000
cluster-announce-ip 127.0.0.1
repl-diskless-sync-delay 0
EOF2
done

# Start all Redis instances
PIDS=()
for port in "${PORTS[@]}"; do
    redis-server "$CLUSTER_DIR/$port/node.conf" &
    PIDS+=($!)
done

# Wait for all nodes to be ready.  A node exits when another process has its
# data port or its bus port.  On the host's network that other process can be a
# Redis too, and it would answer a ping on the port, so ping the Unix socket,
# which only this node answers.
for i in "${!PORTS[@]}"; do
    until redis-cli -s "$CLUSTER_DIR/${PORTS[$i]}/socket" ping 2>/dev/null; do
        if ! kill -0 "${PIDS[$i]}" 2>/dev/null; then
            echo "The node on port ${PORTS[$i]} exited" >&2
            exit 3
        fi
        sleep 0.1
    done
done

# Configure and create cluster
export CLUSTER_PORTS="${PORTS[*]}"
exec /start-cluster.sh
