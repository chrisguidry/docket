#!/bin/bash
# Runs docket-rs's tests against each backend in turn, starting its Redis in
# Docker before the run and removing it after, and fails when any backend
# failed.  A failure on one backend does not stop the runs on the others.
#
#   rust/scripts/test-backends.sh memory redis-8 redis-8-cluster
#
# The backends are memory, redis-6, redis-8, redis-8-cluster, redis-8-acl,
# redis-8-sentinel, valkey-8, and valkey-9.  DOCKET_TEST_PORT moves the
# Redis containers off their default first port, 16379.
set -uo pipefail

cd "$(dirname "$0")/.." || exit
port=${DOCKET_TEST_PORT:-16379}

backend() {
    case "$1" in
    memory) name="Memory" image="" mode="" ;;
    redis-6) name="Redis 6" image="redis:6.2" mode=plain ;;
    redis-8) name="Redis 8" image="redis:8.10" mode=plain ;;
    redis-8-cluster) name="Redis 8 Cluster" image="redis:8.10" mode=cluster ;;
    redis-8-acl) name="Redis 8 with ACL" image="redis:8.10" mode=acl ;;
    redis-8-sentinel) name="Redis 8 with Sentinel" image="redis:8.10" mode=sentinel ;;
    valkey-8) name="Valkey 8" image="valkey/valkey:8.0" mode=plain ;;
    valkey-9) name="Valkey 9" image="valkey/valkey:9.1" mode=plain ;;
    *) return 1 ;;
    esac
}

# Check every name before the first run, so a typo fails at once rather than
# after the backends before it have run.
[ $# -gt 0 ] || set -- "(none)"
for key in "$@"; do
    if ! backend "$key"; then
        echo "unknown backend '$key': use memory, redis-6, redis-8, redis-8-cluster," \
            "redis-8-acl, redis-8-sentinel, valkey-8, or valkey-9" >&2
        exit 2
    fi
done

# test-redis.sh names its containers after their ports, and a sentinel
# backend's second container is 10000 ports above the first.
containers=("docket-rs-test-$port" "docket-rs-test-$((port + 10000))")

# Another checkout's tests may be using these names.  Refuse to start then, so
# that stop only ever removes the containers of this run.
for container in "${containers[@]}"; do
    if docker container inspect "$container" >/dev/null 2>&1; then
        echo "$container is already running: stop it, or set DOCKET_TEST_PORT to another port" >&2
        exit 2
    fi
done

# The next backend reuses the names, so wait until Docker has removed them.
stop() {
    local container
    for container in "${containers[@]}"; do
        docker rm -f "$container" >/dev/null 2>&1
        for _ in {1..300}; do
            docker container inspect "$container" >/dev/null 2>&1 || continue 2
            sleep 0.1
        done
        echo "Docker did not remove $container within 30 seconds" >&2
        exit 1
    done
}
trap stop EXIT

begin() { if [ -n "${GITHUB_ACTIONS:-}" ]; then echo "::group::$1"; else echo "==> $1"; fi; }
end() { if [ -n "${GITHUB_ACTIONS:-}" ]; then echo "::endgroup::"; fi; }

failed=()
for key in "$@"; do
    backend "$key"
    begin "$name"
    if [ -z "$image" ]; then
        # The tests use memory:// when DOCKET_TEST_URL is unset.  An empty
        # value is not the same: some tests read it as a URL.
        env -u DOCKET_TEST_URL cargo test --workspace --all-features --locked
    elif url=$(scripts/test-redis.sh "$image" "$mode" "$port"); then
        DOCKET_TEST_URL=$url cargo test --workspace --all-features --locked
    else
        false
    fi
    status=$?
    stop
    end
    if [ "$status" -ne 0 ]; then
        failed+=("$name")
        if [ -n "${GITHUB_ACTIONS:-}" ]; then
            echo "::error title=Rust tests on $name::The tests failed on $name; its log group has the output."
        fi
    fi
done

if [ ${#failed[@]} -gt 0 ]; then
    joined=$(printf '%s, ' "${failed[@]}")
    echo "The tests failed on ${joined%, }." >&2
    exit 1
fi
