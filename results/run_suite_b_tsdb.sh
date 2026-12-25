#!/usr/bin/env bash
set -euo pipefail

OUT="/home/antigravity/blood-bench/verify-report/tsdb"
GO_BASE="/home/antigravity/blood-bench/baselines/prometheus-tsdb"
GO_BIN="${GO_BASE}/bin/bench_prom_tsdb"
BLOOD_DIR="/home/antigravity/blood-bench/tsdb-blood"
BLOOD_V3="${BLOOD_DIR}/tsdb-blood"
BLOOD_V4="${BLOOD_DIR}/tsdb-blood-v4"
CORES="0-3"
WORKERS="4"

mkdir -p "${OUT}"

run_go_case() {
  local ds="$1"
  local gogc="$2"
  local comp="$3"
  local cref="$4"
  local trials="$5"
  local data="${GO_BASE}/data/${ds}.bin"
  local tag="go_${ds}_gogc${gogc}_wal${comp}_ref${cref}"

  echo "=== [${tag}] (${trials} trials) ==="
  for t in $(seq 1 "${trials}"); do
    local db="${OUT}/work_${tag}_r${t}"
    rm -rf "${db}"
    GOGC="${gogc}" taskset -c "${CORES}" "${GO_BIN}" ingest \
      -data "${data}" -db "${db}" -workers "${WORKERS}" \
      -cache-refs="${cref}" -wal-compress="${comp}" \
      -out-json "${OUT}/${tag}_r${t}_ingest.json" >/dev/null
    GOGC="${gogc}" taskset -c "${CORES}" "${GO_BIN}" replay \
      -db "${db}" -wal-compress="${comp}" \
      -out-json "${OUT}/${tag}_r${t}_replay.json" >/dev/null
    GOGC="${gogc}" taskset -c "${CORES}" "${GO_BIN}" query \
      -db "${db}" -data "${data}" -iters 5 -wal-compress="${comp}" \
      -out-json "${OUT}/${tag}_r${t}_query.json" >/dev/null
    rm -rf "${db}"
  done
  echo "  done ${tag}"
}

run_blood_case() {
  local variant="$1"
  local bin="$2"
  local ds="$3"
  local comp="$4"
  local cref="$5"
  local trials="$6"
  local data="${GO_BASE}/data/${ds}.bin"
  local tag="blood_${variant}_${ds}_wal${comp}_ref${cref}"

  echo "=== [${tag}] (${trials} trials) ==="
  for t in $(seq 1 "${trials}"); do
    local db="${OUT}/work_${tag}_r${t}"
    rm -rf "${db}"
    taskset -c "${CORES}" "${bin}" ingest \
      --data "${data}" --db "${db}" --workers "${WORKERS}" \
      --wal-sync none --wal-compress "${comp}" --cache-refs "${cref}" \
      --out-json "${OUT}/${tag}_r${t}_ingest.json"
    taskset -c "${CORES}" "${bin}" replay \
      --db "${db}" --wal-compress "${comp}" \
      --out-json "${OUT}/${tag}_r${t}_replay.json"
    taskset -c "${CORES}" "${bin}" query \
      --db "${db}" --data "${data}" --iters 5 --wal-compress "${comp}" \
      --out-json "${OUT}/${tag}_r${t}_query.json"
    rm -rf "${db}"
  done
  echo "  done ${tag}"
}

# Warm up page cache on both datasets
cat "${GO_BASE}/data/full_100k.bin" "${GO_BASE}/data/full_250k.bin" >/dev/null

for ds in full_100k full_250k; do
  # Go Prometheus TSDB v3.17.0: GOGC=50, 100, 200 (wal=none, cache-refs=true) x 3 trials
  run_go_case "${ds}" 50  none   true  3
  run_go_case "${ds}" 100 none   true  3
  run_go_case "${ds}" 200 none   true  3
  # Go fairness variants: snappy WAL + uncached label lookup (GOGC=100) x 3 trials
  run_go_case "${ds}" 100 snappy true  3
  run_go_case "${ds}" 100 none   false 3

  # tsdb-blood fair x86-64-v3 (--release): wal=none/snappy, cache-refs=true/false x 3 trials
  run_blood_case "v3" "${BLOOD_V3}" "${ds}" none   true  3
  run_blood_case "v3" "${BLOOD_V3}" "${ds}" snappy true  3
  run_blood_case "v3" "${BLOOD_V3}" "${ds}" none   false 3

  # tsdb-blood optional x86-64-v4 (--lto thin, clearly separated) x 3 trials
  run_blood_case "v4" "${BLOOD_V4}" "${ds}" none   true  3
done

echo "=== Suite B COMPLETE ==="
ls -lh "${OUT}" | head -n 30
echo "Total JSON files: $(ls "${OUT}"/*.json | wc -l)"
