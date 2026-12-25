#!/usr/bin/env bash
set -euo pipefail

# One-command quiet-machine baseline runner for Redpanda Connect v4.125.0
# Runs both default pipeline.yaml and batch-tuned pipeline_batched.yaml
# on data/cdc_500k.ndjson (500k events / 252.5 MiB) across 1 thread (core 0) and 4 threads (cores 0-3),
# verifying every output bit-for-bit against out/golden_500k.json!

BASE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${1:-${BASE}/out/quiet-baseline}"
mkdir -p "${OUT_DIR}"

run_case() {
  local tag="$1"
  local yaml="$2"
  local threads="$3"
  local pins="$4"
  local out_ndjson="${OUT_DIR}/${tag}.ndjson"
  local metrics="${OUT_DIR}/${tag}_metrics.json"

  echo "=== [Redpanda Connect ${tag}] threads=${threads} cores=${pins} ==="
  "${BASE}/scripts/run_redpanda_connect.sh" \
    "${BASE}/data/cdc_500k.ndjson" "${out_ndjson}" "${threads}" "${metrics}" "${yaml}" "${pins}"

  "${BASE}/bin/cdc_tool" verify -input "${out_ndjson}" -expected "${BASE}/out/golden_500k.json"
  rm -f "${out_ndjson}"
}

run_case "rc_default_1t" "${BASE}/config/pipeline.yaml" 1 "0"
run_case "rc_default_4t" "${BASE}/config/pipeline.yaml" 4 "0-3"
run_case "rc_batched_1t" "${BASE}/config/pipeline_batched.yaml" 1 "0"
run_case "rc_batched_4t" "${BASE}/config/pipeline_batched.yaml" 4 "0-3"

echo "=== Redpanda Connect quiet baseline complete. Reports in ${OUT_DIR} ==="
ls -lh "${OUT_DIR}"
