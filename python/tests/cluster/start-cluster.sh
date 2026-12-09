#!/bin/bash
set -e

# Ports from environment (set by entrypoint.sh).  With CLUSTER_REPLICAS=1 and
# six ports, the first three nodes are primaries and the last three replicas.
# One port makes a cluster of one primary that owns every slot.
PORTS=${CLUSTER_PORTS:?CLUSTER_PORTS required}
REPLICAS=${CLUSTER_REPLICAS:-0}
PORT0=${PORTS%% *}

NODES=()
for port in $PORTS; do
    NODES+=("127.0.0.1:$port")
done

# Create the cluster - nodes use the same ports internally and externally
# so no address translation is needed by clients.  redis-cli refuses to
# create a cluster of fewer than three primaries.
if [ ${#NODES[@]} -eq 1 ]; then
    redis-cli -p $PORT0 cluster addslots $(seq 0 16383) > /dev/null
else
    redis-cli --cluster create "${NODES[@]}" \
        --cluster-replicas "$REPLICAS" --cluster-yes
fi

# Wait for cluster to be healthy
until redis-cli -p $PORT0 cluster info | grep -q "cluster_state:ok"; do
    sleep 0.2
done

echo "Cluster is ready on ports $PORTS"

# Keep container running
tail -f /dev/null
