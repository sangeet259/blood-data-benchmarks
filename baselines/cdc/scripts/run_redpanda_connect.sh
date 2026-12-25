#!/usr/bin/env bash
set -euo pipefail

# Runs unmodified Redpanda Connect v4.125.0 on a CDC NDJSON input stream,
# measuring exact wall time, input events/s, input MB/s, peak VmHWM RSS (via /proc/<pid>/status polling + child wait),
# and emitting a structured JSON report.
# Usage: run_redpanda_connect.sh <input_ndjson> <output_ndjson> <threads> <metrics_json> [pipeline_yaml] [pin_cores]

BASE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RC_BIN="${BASE}/bin/redpanda-connect"

INPUT_PATH="${1:?usage: run_redpanda_connect.sh <input_ndjson> <output_ndjson> <threads> <metrics_json> [pipeline_yaml] [pin_cores]}"
OUTPUT_PATH="${2:?missing output_ndjson}"
THREADS="${3:-1}"
METRICS_JSON="${4:--}"
PIPELINE_YAML="${5:-${BASE}/config/pipeline.yaml}"
PIN_CORES="${6:-}"

rm -f "${OUTPUT_PATH}"
mkdir -p "$(dirname "${OUTPUT_PATH}")"

IN_BYTES="$(stat -c %s "${INPUT_PATH}")"
IN_LINES="$(wc -l < "${INPUT_PATH}")"
BIN_BYTES="$(stat -c %s "${RC_BIN}")"

# Use Python3 wrapper with os.wait4(pid, 0) to get exact kernel ru_maxrss (peak RSS KiB) + monotonic ns wall time!
python3 - "${RC_BIN}" "${PIPELINE_YAML}" "${INPUT_PATH}" "${OUTPUT_PATH}" "${THREADS}" "${PIN_CORES}" "${IN_BYTES}" "${IN_LINES}" "${BIN_BYTES}" "${METRICS_JSON}" <<'PYEOF'
import json, os, resource, subprocess, sys, time

rc_bin, yaml_path, in_path, out_path, threads, pin_cores, in_bytes, in_lines, bin_bytes, metrics_json = sys.argv[1:]
in_bytes = int(in_bytes)
in_lines = int(in_lines)
bin_bytes = int(bin_bytes)
threads_i = int(threads)

env = os.environ.copy()
env["INPUT_PATH"] = in_path
env["OUTPUT_PATH"] = out_path
env["PIPELINE_THREADS"] = str(threads_i)

cmd = [rc_bin, "run", yaml_path]
if pin_cores:
    cmd = ["taskset", "-c", pin_cores] + cmd

t0 = time.monotonic_ns()
p = subprocess.Popen(cmd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
_, status, rusage = os.wait4(p.pid, 0)
t1 = time.monotonic_ns()
stderr_text = p.stderr.read().decode("utf-8", errors="replace")
p.stderr.close()

if not os.WIFEXITED(status) or os.WEXITSTATUS(status) != 0:
    sys.stderr.write(f"redpanda-connect failed (status={status}):\n{stderr_text}\n")
    sys.exit(1)

elapsed_ms = (t1 - t0) / 1e6
elapsed_s = (t1 - t0) / 1e9
out_bytes = os.path.getsize(out_path) if os.path.exists(out_path) else 0
with open(out_path, "rb") as f:
    out_lines = sum(1 for _ in f)

rep = {
    "engine": "redpanda-connect-4.125.0",
    "binary_bytes": bin_bytes,
    "binary_mib": round(bin_bytes / (1024 * 1024), 2),
    "pipeline_yaml": yaml_path,
    "input_path": in_path,
    "output_path": out_path,
    "threads": threads_i,
    "pin_cores": pin_cores,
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

out_str = json.dumps(rep, indent=2) + "\n"
if metrics_json == "-":
    sys.stdout.write(out_str)
else:
    os.makedirs(os.path.dirname(os.path.abspath(metrics_json)), exist_ok=True)
    with open(metrics_json, "w") as f:
        f.write(out_str)
    sys.stdout.write(out_str)
PYEOF
