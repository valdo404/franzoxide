#!/usr/bin/env bash
# End to end test: starts the compose stack (Kafka, Schema Registry,
# SeaweedFS, Iceberg REST, BigQuery emulator, two franzoxide workers) with
# the NATS, cloud storage, database and JVM overlays (the workers run the
# franzoxide-jvm image), then runs the end to end tests of the connectors.
#
#   scripts/e2e.sh            build, run, tear down
#   KEEP=1 scripts/e2e.sh     leave the stack running
#   NO_BUILD=1 scripts/e2e.sh use the already built image
#   STATE=1 scripts/e2e.sh    keep the workers' state in PostgreSQL
set -euo pipefail
cd "$(dirname "$0")/.."
# Read by every docker compose call, those of the tests included.
export COMPOSE_FILE=docker-compose.yml:docker-compose.nats.yml:docker-compose.cloud.yml:docker-compose.databases.yml:docker-compose.jvm.yml
[ -n "${STATE:-}" ] && COMPOSE_FILE="$COMPOSE_FILE:docker-compose.state.yml"

cleanup() {
    status=$?
    if [ "$status" -ne 0 ]; then
        docker compose ps -a || true
        docker compose logs --tail 200 || true
    fi
    [ -n "${KEEP:-}" ] || docker compose down -v
    exit "$status"
}
trap cleanup EXIT

# The connect-file plugin of the JVM overlay.
mvn -q -B -f crates/franzoxide-jvm-host/java/pom.xml package

build=(--build)
[ -n "${NO_BUILD:-}" ] && build=(--no-build)
docker compose up -d "${build[@]}" --wait --wait-timeout 180

FRANZOXIDE_E2E=1 cargo test --no-fail-fast -p franzoxide-storage-sink -p franzoxide-iceberg-sink -p franzoxide-bigquery-sink -p franzoxide-nats-connectors \
    -p franzoxide-jdbc-connectors -p franzoxide-clickhouse-sink -p franzoxide-jvm-host --test e2e -- --nocapture
