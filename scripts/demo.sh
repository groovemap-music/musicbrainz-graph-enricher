#!/usr/bin/env bash
# `just demo`: throwaway local Neo4j + RabbitMQ, two seeded nodes, one fixture event.
# Pulls nothing: both images must already be present (override with DEMO_NEO4J_IMAGE /
# DEMO_RABBITMQ_IMAGE; a bare image ID works). Every port is loopback-only, and when this returns the
# service has exited and the containers are removed.
set -euo pipefail

neo4j_image="${DEMO_NEO4J_IMAGE:-neo4j:2026-community@sha256:dbc377fb9cd8fe8dabc19d3041b197d5ca0ef8bae514cea175b8df265e5b7a76}"
rabbit_image="${DEMO_RABBITMQ_IMAGE:-rabbitmq:4}"
password="demo-only-password"
suffix="$$"
neo4j_name="gm-enricher-demo-neo4j-${suffix}"
rabbit_name="gm-enricher-demo-rabbitmq-${suffix}"
service_pid=""

missing=()
for image in "${neo4j_image}" "${rabbit_image}"; do
    docker image inspect "${image}" >/dev/null 2>&1 || missing+=("${image}")
done
if (( ${#missing[@]} > 0 )); then
    echo "ERROR this demo never pulls, and not every image it needs is present locally. Run:" >&2
    printf '    docker pull %s\n' "${missing[@]}" >&2
    echo "or set DEMO_NEO4J_IMAGE / DEMO_RABBITMQ_IMAGE to images you already have." >&2
    exit 2
fi

stop_service() {
    [[ -n "${service_pid}" ]] || return 0
    kill "${service_pid}" 2>/dev/null || true
    for _attempt in $(seq 1 150); do  # it finishes its deliveries first; give it 30 seconds
        kill -0 "${service_pid}" 2>/dev/null || break
        sleep 0.2
    done
    kill -KILL "${service_pid}" 2>/dev/null || true
    wait "${service_pid}" 2>/dev/null || true
}

cleanup() {
    stop_service
    docker rm --force --volumes "${neo4j_name}" "${rabbit_name}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker run --detach --rm --name "${neo4j_name}" --publish 127.0.0.1::7687 \
    --env "NEO4J_AUTH=neo4j/${password}" \
    --env NEO4J_server_memory_heap_initial__size=256m --env NEO4J_server_memory_heap_max__size=256m \
    "${neo4j_image}" >/dev/null
docker run --detach --rm --name "${rabbit_name}" --publish 127.0.0.1::5672 \
    --env RABBITMQ_DEFAULT_USER=groovemap --env "RABBITMQ_DEFAULT_PASS=${password}" \
    "${rabbit_image}" >/dev/null

echo "waiting for Neo4j and RabbitMQ..."
ready=false
for _attempt in $(seq 1 60); do
    if docker exec "${neo4j_name}" cypher-shell --username neo4j --password "${password}" "RETURN 1" >/dev/null 2>&1 \
        && docker exec "${rabbit_name}" rabbitmq-diagnostics -q check_running >/dev/null 2>&1; then
        ready=true
        break
    fi
    sleep 2
done
if [[ "${ready}" != true ]]; then
    echo "ERROR the demo containers did not become ready within 120 seconds" >&2
    exit 1
fi

neo4j_port="$(docker port "${neo4j_name}" 7687/tcp | head -n1)"; neo4j_port="${neo4j_port##*:}"
rabbit_port="$(docker port "${rabbit_name}" 5672/tcp | head -n1)"; rabbit_port="${rabbit_port##*:}"

python="$(uv run python -c 'import sys; print(sys.executable)')"  # run the service directly so the pid is its own

export NEO4J_URI="bolt://127.0.0.1:${neo4j_port}" NEO4J_USERNAME=neo4j NEO4J_PASSWORD="${password}"
export AMQP_URL="amqp://groovemap:${password}@127.0.0.1:${rabbit_port}/%2F"

uv run python scripts/demo.py seed

NEO4J_HOST="${NEO4J_URI}" RABBITMQ_HOST=127.0.0.1 RABBITMQ_PORT="${rabbit_port}" \
    RABBITMQ_USERNAME=groovemap RABBITMQ_PASSWORD="${password}" \
    STARTUP_DELAY=0 LOG_FILE= PROFILING_LOG_FILE= HEALTH_PORT=18001 \
    "${python}" scripts/demo.py serve >/dev/null 2>&1 &
service_pid=$!

# The service declares and binds its queues at startup; wait for them so the fanout keeps the event.
queue="$(uv run python -c 'from brainzgraphinator.queue_names import queue_name; print(queue_name("brainzgraphinator", "artists"))')"
bound=false
for _attempt in $(seq 1 60); do
    if docker exec "${rabbit_name}" rabbitmqctl -q list_queues name 2>/dev/null | grep -qx "${queue}"; then
        bound=true
        break
    fi
    sleep 1
done
if [[ "${bound}" != true ]]; then
    echo "ERROR the service did not declare ${queue} within 60 seconds" >&2
    exit 1
fi

uv run python scripts/demo.py publish
uv run python scripts/demo.py verify --timeout 60
