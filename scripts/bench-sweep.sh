#!/usr/bin/env bash
# Times the withdrawal sweep against catalog size:
#
#   bash scripts/bench-sweep.sh --stream artists --nodes 1000000 3000000 10300000
#   bash scripts/bench-sweep.sh --stream releases --nodes 1000000 5000000 19600000
#
# About a million stale releases, more than one read returns: --nodes 19600000 --stale-share 0.25.
# With an index on mb_dump_version beside none: --index none nodes edges.
#
# Pulls nothing: the Neo4j image must already be present. BENCH_HEAP and BENCH_PAGECACHE size the
# server; the defaults leave room on a 16 GB machine. See scripts/bench_sweep.py for the options.
set -euo pipefail

container="${NEO4J_INTEGRATION_CONTAINER:-groovemap-musicbrainz-graph-sweep-$$}"
image="${NEO4J_INTEGRATION_IMAGE:-neo4j:2026-community@sha256:dbc377fb9cd8fe8dabc19d3041b197d5ca0ef8bae514cea175b8df265e5b7a76}"
password="${NEO4J_INTEGRATION_PASSWORD:-integration-test-password}"
heap="${BENCH_HEAP:-3g}"
pagecache="${BENCH_PAGECACHE:-6g}"

if ! docker image inspect "${image}" >/dev/null 2>&1; then
    echo "ERROR image ${image} is not present locally; this benchmark never pulls. Run: docker pull ${image}" >&2
    exit 2
fi

cleanup() {
    # --volumes also removes the container's anonymous data/log volumes (named volumes are kept).
    docker rm --force --volumes "${container}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# The transaction log of the seed is not needed again, so keep only its newest file. Community cannot
# checkpoint on request, so it does every 10 s and bench_sweep.py waits for one (see there).
docker run --detach --rm \
    --name "${container}" \
    --publish 127.0.0.1::7687 \
    --env "NEO4J_AUTH=neo4j/${password}" \
    --env "NEO4J_server_memory_heap_initial__size=${heap}" \
    --env "NEO4J_server_memory_heap_max__size=${heap}" \
    --env "NEO4J_server_memory_pagecache_size=${pagecache}" \
    --env "NEO4J_db_tx__log_rotation_retention__policy=keep_none" \
    --env "NEO4J_db_checkpoint=PERIODIC" \
    --env "NEO4J_db_checkpoint_interval_time=10s" \
    "${image}" >/dev/null

ready=false
for _attempt in $(seq 1 60); do
    if docker exec "${container}" cypher-shell --username neo4j --password "${password}" "RETURN 1" >/dev/null 2>&1; then
        ready=true
        break
    fi
    sleep 2
done

if [[ "${ready}" != true ]]; then
    docker logs "${container}" >&2
    echo "Neo4j did not become ready within 120 seconds" >&2
    exit 1
fi

published="$(docker port "${container}" 7687/tcp)"
port="${published##*:}"
# Use direct Bolt for the random host port. Routing would accept the container's advertised
# 7687 address and leave this disposable, loopback-only endpoint.
NEO4J_URI="bolt://127.0.0.1:${port}" \
NEO4J_INTEGRATION_USER=neo4j \
NEO4J_INTEGRATION_PASSWORD="${password}" \
BENCH_CONTAINER="${container}" \
    uv run python scripts/bench_sweep.py "$@"
