#!/usr/bin/env bash
# End to end test: starts the compose stack (Kafka, Schema Registry,
# SeaweedFS, two franzoxide workers), then produces Avro, JSON Schema and
# Protobuf records and checks the JSON, Avro and Parquet objects written to S3.
#
#   scripts/e2e.sh            build, run, tear down
#   KEEP=1 scripts/e2e.sh     leave the stack running
#   NO_BUILD=1 scripts/e2e.sh use the already built image
set -euo pipefail
cd "$(dirname "$0")/.."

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

build=(--build)
[ -n "${NO_BUILD:-}" ] && build=(--no-build)
docker compose up -d "${build[@]}" --wait --wait-timeout 180

FRANZOXIDE_E2E=1 cargo test --no-fail-fast -p franzoxide-s3-sink -p franzoxide-iceberg-sink -p franzoxide-bigquery-sink -p franzoxide-nats-connectors --test e2e -- --nocapture
