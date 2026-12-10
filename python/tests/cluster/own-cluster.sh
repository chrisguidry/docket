#!/bin/bash
# Runs a cluster beside others in one container, for tests that pause and stop
# nodes.  CLUSTER_DIR names the cluster, and must not exist before the start.
#
#   own-cluster.sh start    start the cluster, and return once it is ready
#   own-cluster.sh pause    stop its nodes from running, with their ports open
#   own-cluster.sh stop     kill its nodes, and remove CLUSTER_DIR
#
# entrypoint.sh reads the cluster's ports and the rest of the environment.
#
# All of a cluster's processes are in one process group, and a signal to the
# group reaches only the nodes that still run.  The group's ID is the PID of its
# first process, which runs until `stop` kills the group.  Until then Linux gives
# that number to no other process, even after every node has exited.
set -e

: "${CLUSTER_DIR:?CLUSTER_DIR required}"

# The states of the group's processes, apart from those that a signal stopped
# and those that exited.  In /proc/PID/stat, the state, the parent's PID, and the
# group's ID follow the process's name, which is in parentheses.
running() {
    cat /proc/[0-9]*/stat 2>/dev/null |
        awk -v group="$1" '{ sub(/.*\) /, "") } $3 == group && $1 !~ /[TZX]/ { print $1 }'
}

kill_group() {
    kill -KILL -- "-$1"
    # The group exists until the last of its processes is reaped
    while kill -0 -- "-$1" 2>/dev/null; do sleep 0.02; done
    rm -rf "$CLUSTER_DIR"
}

case "$1" in
start)
    mkdir "$CLUSTER_DIR"
    output=$CLUSTER_DIR/output
    setsid bash -c '/entrypoint.sh; echo $? > "$CLUSTER_DIR/failed"; exec sleep infinity' \
        > "$output" 2>&1 < /dev/null &
    group=$!
    echo "$group" > "$CLUSTER_DIR/group"
    until grep -q "^Cluster is ready" "$output"; do
        if [ -s "$CLUSTER_DIR/failed" ] || [ "$SECONDS" -ge 30 ]; then
            # entrypoint.sh's exit code, or timeout's
            code=$(cat "$CLUSTER_DIR/failed" 2>/dev/null || echo 124)
            cat "$output"
            kill_group "$group"
            exit "$code"
        fi
        sleep 0.05
    done
    ;;
pause)
    group=$(< "$CLUSTER_DIR/group")
    kill -STOP -- "-$group"
    # kill returns before the signal has stopped every process
    while [ -n "$(running "$group")" ]; do sleep 0.02; done
    ;;
stop)
    # A start that failed has already removed the directory
    if [ -e "$CLUSTER_DIR/group" ]; then
        kill_group "$(< "$CLUSTER_DIR/group")"
    fi
    ;;
*)
    echo "usage: own-cluster.sh start|pause|stop" >&2
    exit 2
    ;;
esac
