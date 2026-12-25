#!/usr/bin/env bash
# Downloads unmodified upstream releases (Redpanda Connect v4.125.0, Apache Kafka 4.4.0),
# builds the Go/Java baseline harnesses, and builds all three Blood 0.0.22 release binaries.
# Prerequisites: Linux x86_64, blood 0.0.22 (https://blood-lang.org/), go 1.24+, openjdk 21, curl, tar.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export PATH="$HOME/.blood/bin:$PATH"

command -v blood >/dev/null || { echo "Install Blood first: curl -fsSLO https://github.com/anomalyco/blood/raw/HEAD/tools/install/install.sh && sh install.sh" >&2; exit 1; }
command -v go >/dev/null || { echo "go not found on PATH" >&2; exit 1; }
command -v javac >/dev/null || { echo "OpenJDK 21 (javac/java) not found on PATH" >&2; exit 1; }

echo "=== [1/4] Building Blood release binaries (fair x86-64-v3) ==="
(cd "$ROOT/cdc-blood" && mkdir -p bin && blood build --release -o bin/cdc-blood-rel . && blood test --release .)
(cd "$ROOT/kafka-blood" && ./scripts/build.sh && blood test --release .)
(cd "$ROOT/tsdb-blood" && blood build --release -o tsdb-blood . && blood test --release .)

echo "=== [2/4] Setting up Redpanda Connect v4.125.0 + CDC dataset tool ==="
CDC_BASE="$ROOT/baselines/cdc"
mkdir -p "$CDC_BASE/bin" "$CDC_BASE/data" "$CDC_BASE/out"
if [[ ! -x "$CDC_BASE/bin/redpanda-connect" ]]; then
  curl -fsSL "https://github.com/redpanda-data/connect/releases/download/v4.125.0/redpanda-connect_4.125.0_linux_amd64.tar.gz" \
    | tar -xz -C "$CDC_BASE/bin" redpanda-connect
fi
(cd "$CDC_BASE/tools" && go build -o "$CDC_BASE/bin/cdc_tool" cdc_gen_verify.go)
"$CDC_BASE/bin/cdc_tool" generate -count 10000 -seed 42 -out "$CDC_BASE/data/cdc_smoke.ndjson"
"$CDC_BASE/bin/cdc_tool" generate -count 500000 -seed 42 -out "$CDC_BASE/data/cdc_500k.ndjson"
"$CDC_BASE/bin/cdc_tool" golden -input "$CDC_BASE/data/cdc_smoke.ndjson" -out "$CDC_BASE/out/golden_smoke.json"
"$CDC_BASE/bin/cdc_tool" golden -input "$CDC_BASE/data/cdc_500k.ndjson" -out "$CDC_BASE/out/golden_500k.json"

echo "=== [3/4] Setting up Apache Kafka 4.4.0 + wire/log harnesses ==="
K_BASE="$ROOT/baselines/kafka"
mkdir -p "$K_BASE/bin" "$K_BASE/log-engine/classes"
if [[ ! -d "$K_BASE/kafka_2.13-4.4.0" ]]; then
  curl -fsSL "https://dlcdn.apache.org/kafka/4.4.0/kafka_2.13-4.4.0.tgz" \
    | tar -xz -C "$K_BASE"
fi
(cd "$K_BASE/wire-client" && go build -o "$K_BASE/bin/kafka_wire_bench" main.go)
javac -cp "$K_BASE/kafka_2.13-4.4.0/libs/*" -d "$K_BASE/log-engine/classes" \
  "$K_BASE/log-engine/KafkaLogBench.java" "$K_BASE/log-engine/FairJavaScan.java"
java -cp "$K_BASE/log-engine/classes:$K_BASE/kafka_2.13-4.4.0/libs/*" KafkaLogBench generate \
  "$K_BASE/data-full" 1000000 100000 256 42 "$K_BASE/data-full/golden_full.json"

echo "=== [4/4] Setting up Prometheus TSDB v3.17.0 Go harness + datasets ==="
P_BASE="$ROOT/baselines/prometheus-tsdb"
mkdir -p "$P_BASE/bin" "$P_BASE/data" "$P_BASE/out"
(cd "$P_BASE" && go build -o bin/bench_prom_tsdb .)
"$P_BASE/bin/bench_prom_tsdb" generate -series 100000 -scrapes 60 -seed 42 -out "$P_BASE/data/full_100k.bin"
"$P_BASE/bin/bench_prom_tsdb" generate -series 250000 -scrapes 24 -seed 42 -out "$P_BASE/data/full_250k.bin"
"$P_BASE/bin/bench_prom_tsdb" generate -series 500000 -scrapes 20 -seed 42 -out "$P_BASE/data/full_500k.bin"

echo "All Blood engines, upstream baselines, and deterministic datasets are ready."
