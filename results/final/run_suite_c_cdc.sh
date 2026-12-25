#!/usr/bin/env bash
set -euo pipefail

OUT="/home/antigravity/blood-bench/verify-report/final/cdc"
BASE="/home/antigravity/blood-bench/cdc-bench/baseline"
RC="${BASE}/bin/redpanda-connect"
TOOL="${BASE}/bin/cdc_tool"
BLOOD_DIR="/home/antigravity/blood-bench/cdc-bench/cdc-blood"
DATA500K="${BASE}/data/cdc_500k.ndjson"
GOLDEN500K="${BASE}/out/golden_500k.json"
ONE_LINE="${OUT}/one_line.ndjson"

mkdir -p "${OUT}"
head -n 1 "${BASE}/data/cdc_smoke.ndjson" > "${ONE_LINE}"

# Helper: measure ANY command with exact monotonic ns wall time + kernel os.wait4 ru_maxrss
measure_cmd() {
  local label="$1"
  local in_path="$2"
  local out_path="$3"
  local metrics_json="$4"
  shift 4
  rm -f "${out_path}"
  python3 - "${label}" "${in_path}" "${out_path}" "${metrics_json}" "$@" <<'PYEOF'
import json, os, subprocess, sys, time

label, in_path, out_path, metrics_json = sys.argv[1:5]
cmd = sys.argv[5:]
in_bytes = os.path.getsize(in_path)
with open(in_path, "rb") as f:
    in_lines = sum(1 for _ in f)

t0 = time.monotonic_ns()
p = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
_, status, rusage = os.wait4(p.pid, 0)
t1 = time.monotonic_ns()
stderr_text = p.stderr.read().decode("utf-8", errors="replace")
p.stderr.close()

if not os.WIFEXITED(status) or os.WEXITSTATUS(status) != 0:
    sys.stderr.write(f"[{label}] FAILED status={status}:\n{stderr_text}\n")
    sys.exit(1)

elapsed_ms = (t1 - t0) / 1e6
elapsed_s = (t1 - t0) / 1e9
out_bytes = os.path.getsize(out_path) if os.path.exists(out_path) else 0
with open(out_path, "rb") as f:
    out_lines = sum(1 for _ in f)

rep = {
    "label": label,
    "cmd": " ".join(cmd),
    "input_events": in_lines,
    "input_bytes": in_bytes,
    "output_events": out_lines,
    "output_bytes": out_bytes,
    "elapsed_ms": round(elapsed_ms, 3),
    "input_events_per_sec": round(in_lines / elapsed_s, 2),
    "input_mb_per_sec": round((in_bytes / (1024 * 1024)) / elapsed_s, 2),
    "peak_rss_kib": rusage.ru_maxrss,
    "peak_rss_mib": round(rusage.ru_maxrss / 1024.0, 2),
    "user_cpu_ms": round(rusage.ru_utime * 1000.0, 2),
    "sys_cpu_ms": round(rusage.ru_stime * 1000.0, 2),
}
with open(metrics_json, "w") as f:
    json.dump(rep, f, indent=2)
    f.write("\n")
print(f"  {label:30s} elapsed={rep['elapsed_ms']:9.2f}ms  ev/s={rep['input_events_per_sec']:10.1f}  MB/s={rep['input_mb_per_sec']:6.2f}  peak_rss={rep['peak_rss_mib']:6.2f}MiB  out_ev={out_lines}")
PYEOF
}

echo "=== [C.1] Cold Start (1-line input, 3 trials each, kernel wait4 ru_maxrss) ==="
for r in 1 2 3; do
  INPUT_PATH="${ONE_LINE}" OUTPUT_PATH="${OUT}/cs_out.ndjson" PIPELINE_THREADS=1 GOMAXPROCS=1 \
    measure_cmd "rc_cold_r${r}" "${ONE_LINE}" "${OUT}/cs_out.ndjson" "${OUT}/cold_rc_r${r}.json" \
    taskset -c 0 "${RC}" run "${BASE}/config/pipeline.yaml"
done
for r in 1 2 3; do
  measure_cmd "cdc_blood_cold_r${r}" "${ONE_LINE}" "${OUT}/cs_out.ndjson" "${OUT}/cold_blood_r${r}.json" \
    taskset -c 0 "${BLOOD_DIR}/bin/cdc-blood" run --config "${BASE}/config/pipeline.json" \
    --input "${ONE_LINE}" --output "${OUT}/cs_out.ndjson" --threads 1
done
for r in 1 2 3; do
  measure_cmd "cdc_blood_rel_cold_r${r}" "${ONE_LINE}" "${OUT}/cs_out.ndjson" "${OUT}/cold_blood_rel_r${r}.json" \
    taskset -c 0 "${BLOOD_DIR}/bin/cdc-blood-rel" run --config "${BASE}/config/pipeline.json" \
    --input "${ONE_LINE}" --output "${OUT}/cs_out.ndjson" --threads 1
done
rm -f "${OUT}/cs_out.ndjson"

echo "=== Warm OS page cache on cdc_500k.ndjson ==="
cat "${DATA500K}" >/dev/null

echo "=== [C.2] Redpanda Connect v4.125.0 Full 500k (252.54 MiB -> 328,144 surviving) ==="
# Default 1t
INPUT_PATH="${DATA500K}" OUTPUT_PATH="${OUT}/tmp_500k.ndjson" PIPELINE_THREADS=1 GOMAXPROCS=1 \
  measure_cmd "rc_default_1t" "${DATA500K}" "${OUT}/tmp_500k.ndjson" "${OUT}/rc_default_1t.json" \
  taskset -c 0 "${RC}" run "${BASE}/config/pipeline.yaml"
"${TOOL}" verify -input "${OUT}/tmp_500k.ndjson" -expected "${GOLDEN500K}" | tee "${OUT}/rc_default_1t_verify.txt"
rm -f "${OUT}/tmp_500k.ndjson"

# Default 4t
INPUT_PATH="${DATA500K}" OUTPUT_PATH="${OUT}/tmp_500k.ndjson" PIPELINE_THREADS=4 GOMAXPROCS=4 \
  measure_cmd "rc_default_4t" "${DATA500K}" "${OUT}/tmp_500k.ndjson" "${OUT}/rc_default_4t.json" \
  taskset -c 0-3 "${RC}" run "${BASE}/config/pipeline.yaml"
"${TOOL}" verify -input "${OUT}/tmp_500k.ndjson" -expected "${GOLDEN500K}" | tee "${OUT}/rc_default_4t_verify.txt"
rm -f "${OUT}/tmp_500k.ndjson"

# Batched (count=1024) 1t
INPUT_PATH="${DATA500K}" OUTPUT_PATH="${OUT}/tmp_500k.ndjson" PIPELINE_THREADS=1 GOMAXPROCS=1 \
  measure_cmd "rc_batched_1t" "${DATA500K}" "${OUT}/tmp_500k.ndjson" "${OUT}/rc_batched_1t.json" \
  taskset -c 0 "${RC}" run "${BASE}/config/pipeline_batched.yaml"
"${TOOL}" verify -input "${OUT}/tmp_500k.ndjson" -expected "${GOLDEN500K}" | tee "${OUT}/rc_batched_1t_verify.txt"
rm -f "${OUT}/tmp_500k.ndjson"

# Batched (count=1024) 4t
INPUT_PATH="${DATA500K}" OUTPUT_PATH="${OUT}/tmp_500k.ndjson" PIPELINE_THREADS=4 GOMAXPROCS=4 \
  measure_cmd "rc_batched_4t" "${DATA500K}" "${OUT}/tmp_500k.ndjson" "${OUT}/rc_batched_4t.json" \
  taskset -c 0-3 "${RC}" run "${BASE}/config/pipeline_batched.yaml"
"${TOOL}" verify -input "${OUT}/tmp_500k.ndjson" -expected "${GOLDEN500K}" | tee "${OUT}/rc_batched_4t_verify.txt"
rm -f "${OUT}/tmp_500k.ndjson"

# Tuned (metrics=none + batch=1024 + meta dedup_key + GOGC=200) 4t
INPUT_PATH="${DATA500K}" OUTPUT_PATH="${OUT}/tmp_500k.ndjson" PIPELINE_THREADS=4 GOMAXPROCS=4 GOGC=200 \
  measure_cmd "rc_tuned_gogc200_4t" "${DATA500K}" "${OUT}/tmp_500k.ndjson" "${OUT}/rc_tuned_gogc200_4t.json" \
  taskset -c 0-3 "${RC}" run "${OUT}/pipeline_batched_tuned.yaml"
"${TOOL}" verify -input "${OUT}/tmp_500k.ndjson" -expected "${GOLDEN500K}" | tee "${OUT}/rc_tuned_gogc200_4t_verify.txt"
rm -f "${OUT}/tmp_500k.ndjson"

echo "=== [C.3] cdc-blood (fair x86-64-v3 --release --lto=thin AND default --release) Full 500k (3 trials each) ==="
for variant in thin rel; do
  if [[ "${variant}" == "thin" ]]; then
    BIN="${BLOOD_DIR}/bin/cdc-blood"
  else
    BIN="${BLOOD_DIR}/bin/cdc-blood-rel"
  fi
  for th in 1 4; do
    pins="0"
    if [[ "${th}" == "4" ]]; then pins="0-3"; fi
    for r in 1 2 3; do
      tag="blood_${variant}_${th}t_r${r}"
      measure_cmd "${tag}" "${DATA500K}" "${OUT}/tmp_500k.ndjson" "${OUT}/${tag}.json" \
        taskset -c "${pins}" "${BIN}" run --config "${BASE}/config/pipeline.json" \
        --input "${DATA500K}" --output "${OUT}/tmp_500k.ndjson" --threads "${th}" \
        --metrics-json "${OUT}/${tag}_internal.json"
      "${TOOL}" verify -strict-order -input "${OUT}/tmp_500k.ndjson" -expected "${GOLDEN500K}" \
        > "${OUT}/${tag}_verify.txt"
      rm -f "${OUT}/tmp_500k.ndjson"
    done
    cat "${OUT}/blood_${variant}_${th}t_r3_verify.txt"
  done
done

rm -f "${ONE_LINE}"
echo "=== Suite C COMPLETE ==="
