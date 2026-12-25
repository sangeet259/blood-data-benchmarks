#!/usr/bin/env bash
set -euo pipefail

OUT="/home/antigravity/blood-bench/verify-report/final/tsdb"
GO_BASE="/home/antigravity/blood-bench/baselines/prometheus-tsdb"
GO_BIN="${GO_BASE}/bin/bench_prom_tsdb"
BLOOD_V3="/home/antigravity/blood-bench/tsdb-blood/tsdb-blood"
BLOOD_V4="/home/antigravity/blood-bench/tsdb-blood/tsdb-blood-v4"
WORKERS="4"

mkdir -p "${OUT}"

echo "=== Warming OS page cache on 100k, 250k, 500k datasets ==="
cat "${GO_BASE}/data/full_100k.bin" "${GO_BASE}/data/full_250k.bin" "${GO_BASE}/data/full_500k.bin" >/dev/null

run_go_500k() {
  local gogc="$1"
  local data="${GO_BASE}/data/full_500k.bin"
  local tag="go_full_500k_gogc${gogc}_walnone_reftrue"
  echo "=== [${tag}] (3 trials) ==="
  for r in 1 2 3; do
    local db="${OUT}/work_${tag}_r${r}"
    rm -rf "${db}"
    GOGC="${gogc}" taskset -c 0-3 "${GO_BIN}" ingest \
      -data "${data}" -db "${db}" -workers "${WORKERS}" \
      -cache-refs=true -wal-compress=none \
      -out-json "${OUT}/${tag}_r${r}_ingest.json" >/dev/null
    GOGC="${gogc}" taskset -c 0-3 "${GO_BIN}" replay \
      -db "${db}" -wal-compress=none \
      -out-json "${OUT}/${tag}_r${r}_replay.json" >/dev/null
    GOGC="${gogc}" taskset -c 0-3 "${GO_BIN}" query \
      -db "${db}" -data "${data}" -iters 5 -wal-compress=none \
      -out-json "${OUT}/${tag}_r${r}_query.json" >/dev/null
    rm -rf "${db}"
  done
  echo "  done ${tag}"
}

run_blood_r2() {
  local variant="$1"
  local bin="$2"
  local ds="$3"
  local comp="$4"
  local cref="$5"
  local do_live_q="$6"
  local data="${GO_BASE}/data/${ds}.bin"
  local tag="blood_${variant}_${ds}_wal${comp}_ref${cref}"
  echo "=== [${tag}] (3 trials) ==="
  for r in 1 2 3; do
    local db="${OUT}/work_${tag}_r${r}"
    rm -rf "${db}"
    if [[ "${do_live_q}" == "yes" && "${r}" == "1" ]]; then
      # Trial 1 also verifies live in-process query right after unified ingest!
      # Note: --verify-query-out runs AFTER ingest timer stops, so ingest timing is unaffected;
      # we still check all 3 trials for clean ingest timing + RSS!
      taskset -c 0-3 "${bin}" ingest \
        --data "${data}" --db "${db}" --workers "${WORKERS}" \
        --wal-sync none --wal-compress "${comp}" --cache-refs "${cref}" \
        --out-json "${OUT}/${tag}_r${r}_ingest.json" \
        --verify-query-out "${OUT}/${tag}_r${r}_live_query.json"
    else
      taskset -c 0-3 "${bin}" ingest \
        --data "${data}" --db "${db}" --workers "${WORKERS}" \
        --wal-sync none --wal-compress "${comp}" --cache-refs "${cref}" \
        --out-json "${OUT}/${tag}_r${r}_ingest.json"
    fi
    taskset -c 0-3 "${bin}" replay \
      --db "${db}" --wal-compress "${comp}" \
      --out-json "${OUT}/${tag}_r${r}_replay.json"
    taskset -c 0 "${bin}" query \
      --db "${db}" --data "${data}" --iters 5 --wal-compress "${comp}" \
      --out-json "${OUT}/${tag}_r${r}_query.json"
    rm -rf "${db}"
  done
  echo "  done ${tag}"
}

# 1. Go Prometheus TSDB v3.17.0 quiet-machine baseline on full_500k (GOGC=50, 100, 200)
run_go_500k 50
run_go_500k 100
run_go_500k 200

# 2. Updated tsdb-blood fair x86-64-v3 (--release) on 100k, 250k, 500k
run_blood_r2 "v3" "${BLOOD_V3}" "full_100k" "none"   "true"  "yes"
run_blood_r2 "v3" "${BLOOD_V3}" "full_100k" "snappy" "true"  "no"
run_blood_r2 "v3" "${BLOOD_V3}" "full_100k" "none"   "false" "no"
run_blood_r2 "v3" "${BLOOD_V3}" "full_250k" "none"   "true"  "yes"
run_blood_r2 "v3" "${BLOOD_V3}" "full_250k" "snappy" "true"  "no"
run_blood_r2 "v3" "${BLOOD_V3}" "full_500k" "none"   "true"  "yes"

# 3. Optional tsdb-blood-v4 (x86-64-v4 --lto thin, clearly separated appendix)
run_blood_r2 "v4" "${BLOOD_V4}" "full_100k" "none"   "true"  "no"
run_blood_r2 "v4" "${BLOOD_V4}" "full_500k" "none"   "true"  "no"

echo "=== Suite B Round-2 COMPLETE ==="
echo "Total JSON files: $(ls "${OUT}"/*.json | wc -l)"
