#!/usr/bin/env bash
set -euo pipefail

BASE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KAFKA_HOME="${BASE}/kafka_2.13-4.4.0"

ADDR="${1:-127.0.0.1:9092}"
TOPIC="${2:-bench-official}"
NUM_RECORDS="${3:-20000}"
RECORD_SIZE="${4:-512}"
LINGER_MS="${5:-0}"
BATCH_SIZE="${6:-16384}"
ACKS="${7:-1}"
PIN_CORES="${8:-}"

run_cmd() {
  if [[ -n "${PIN_CORES}" ]]; then
    taskset -c "${PIN_CORES}" "$@"
  else
    "$@"
  fi
}

echo "=== [1/3] Create topic ${TOPIC} on ${ADDR} ==="
run_cmd "${KAFKA_HOME}/bin/kafka-topics.sh" \
  --bootstrap-server "${ADDR}" \
  --create --if-not-exists \
  --topic "${TOPIC}" \
  --partitions 1 \
  --replication-factor 1

echo "=== [2/3] kafka-producer-perf-test.sh (records=${NUM_RECORDS}, size=${RECORD_SIZE}, linger=${LINGER_MS}, batch=${BATCH_SIZE}, acks=${ACKS}) ==="
run_cmd "${KAFKA_HOME}/bin/kafka-producer-perf-test.sh" \
  --topic "${TOPIC}" \
  --num-records "${NUM_RECORDS}" \
  --record-size "${RECORD_SIZE}" \
  --throughput -1 \
  --command-property \
    bootstrap.servers="${ADDR}" \
    acks="${ACKS}" \
    linger.ms="${LINGER_MS}" \
    batch.size="${BATCH_SIZE}" \
    compression.type=none

echo "=== [3/3] kafka-consumer-perf-test.sh (records=${NUM_RECORDS}) ==="
run_cmd "${KAFKA_HOME}/bin/kafka-consumer-perf-test.sh" \
  --bootstrap-server "${ADDR}" \
  --topic "${TOPIC}" \
  --num-records "${NUM_RECORDS}" \
  --timeout 20000 \
  --command-property auto.offset.reset=earliest
