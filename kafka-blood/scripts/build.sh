#!/usr/bin/env bash
set -euo pipefail
export PATH="$HOME/.blood/bin:$PATH"
SCRIPT_DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
ROOT="$(dirname "$SCRIPT_DIR")"
cd "$ROOT"
mkdir -p bin

CPU="${BLOOD_CPU:-x86-64-v3}"
export BLOOD_CPU="$CPU"

blood check .
blood test --release .
blood build --release kafka_blood.broker.main -o bin/kafka-blood-broker-rel
blood build --release --lto=thin kafka_blood.broker.main -o bin/kafka-blood-broker-thin
blood build --release kafka_blood.log.main -o bin/kafka-blood-log-rel
blood build --release --lto=thin kafka_blood.log.main -o bin/kafka-blood-log-thin
cp -f bin/kafka-blood-broker-thin bin/kafka-blood-broker
cp -f bin/kafka-blood-log-thin bin/kafka-blood-log
ls -lh bin/
