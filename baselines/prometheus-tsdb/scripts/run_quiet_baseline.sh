#!/usr/bin/env bash
set -euo pipefail

# One-command quiet-machine baseline runner for Prometheus TSDB v3.17.0 (Go module v0.317.0)
# Runs both full_100k.bin (100k series x 60 scrapes = 6M samples)
# and full_250k.bin (250k series x 24 scrapes = 6M samples)
# across GOGC=50, GOGC=100, GOGC=200 and WAL compression modes (none, snappy),
# measuring ingest, separate-process WAL cold replay, and 6-query range aggregations.

BASE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${BASE}/bin/bench_prom_tsdb"
OUT_DIR="${1:-${BASE}/out/quiet-baseline}"
PIN_CORES="${2:-0-3}"
WORKERS="${3:-4}"

mkdir -p "${OUT_DIR}"

run_case() {
  local name="$1"
  local data_file="$2"
  local gogc="$3"
  local wal_comp="$4"
  local cache_refs="$5"
  local tag="${name}_gogc${gogc}_wal${wal_comp}_ref${cache_refs}"
  local db_dir="${BASE}/work/quiet_${tag}"

  echo "=== [${tag}] ingest (cores=${PIN_CORES}, workers=${WORKERS}) ==="
  GOGC="${gogc}" taskset -c "${PIN_CORES}" "${BIN}" ingest \
    -data "${data_file}" -db "${db_dir}" -workers "${WORKERS}" \
    -cache-refs="${cache_refs}" -wal-compress="${wal_comp}" \
    -out-json "${OUT_DIR}/${tag}_ingest.json"

  echo "=== [${tag}] separate-process WAL cold replay ==="
  GOGC="${gogc}" taskset -c "${PIN_CORES}" "${BIN}" replay \
    -db "${db_dir}" -wal-compress="${wal_comp}" \
    -out-json "${OUT_DIR}/${tag}_replay.json"

  echo "=== [${tag}] 6-query suite (5 timed iters after warmup) ==="
  GOGC="${gogc}" taskset -c "${PIN_CORES}" "${BIN}" query \
    -db "${db_dir}" -data "${data_file}" -iters 5 \
    -wal-compress="${wal_comp}" \
    -out-json "${OUT_DIR}/${tag}_query.json"

  rm -rf "${db_dir}"
}

for ds in full_100k full_250k; do
  data_path="${BASE}/data/${ds}.bin"
  if [[ ! -f "${data_path}" ]]; then
    echo "error: missing ${data_path}" >&2
    exit 1
  fi
  # Primary apples-to-apples matrix: GOGC=50, 100, 200 with wal-compress=none & cache-refs=true
  for g in 50 100 200; do
    run_case "${ds}" "${data_path}" "${g}" "none" "true"
  done
  # Additional fairness sensitivity: Snappy WAL compression + uncached label-lookup mode at GOGC=100
  run_case "${ds}" "${data_path}" "100" "snappy" "true"
  run_case "${ds}" "${data_path}" "100" "none" "false"
done

echo "=== Prometheus TSDB quiet baseline complete. Reports in ${OUT_DIR} ==="
ls -lh "${OUT_DIR}"
