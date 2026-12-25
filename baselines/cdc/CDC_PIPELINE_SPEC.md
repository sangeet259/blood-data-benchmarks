# Redpanda Connect (`v4.125.0`) Debezium CDC Streaming ETL Baseline & Spec

This directory contains the unmodified upstream **Redpanda Connect `v4.125.0`** (formerly Benthos) baseline binary (`bin/redpanda-connect`, `333.89 MiB`), deterministic Debezium PostgreSQL CDC NDJSON streams, equivalent declarative runtime pipeline configs (YAML for Redpanda Connect, JSON for `cdc-blood`), and a bit-exact canonical JSON SHA-256 verifier (`bin/cdc_tool`).

## 1. Input Stream Format (`data/cdc_smoke.ndjson` & `data/cdc_500k.ndjson`)

Each line is a realistic Debezium PostgreSQL CDC change-event JSON object (~530 bytes/event):

```json
{
  "schema_ver": 1,
  "op": "c|u|d|r",
  "ts_ms": 1700000000004,
  "source": {
    "db": "payments_prod",
    "schema": "public",
    "table": "orders|payments|refunds|invoices",
    "lsn": 98000000000,
    "txId": 500000
  },
  "before": null | { "id": 1, "customer_id": "...", "email": "...", "ssn": "...", "currency": "...", "amount_cents": 1171, "region": "...", "status": "pending", "note": "..." },
  "after":  null | { "id": 1, "customer_id": "...", "email": "...", "ssn": "...", "currency": "...", "amount_cents": 1671, "region": "...", "status": "settled", "note": "..." }
}
```

### Pre-Generated Deterministic Datasets & Golden Oracles

| Dataset | Path | Size | Input Events | Expected Surviving Events | Dropped (`r` / `d` / `<1000` / `dup`) | Golden Oracle (`canonical_sorted_sha256`) |
|---|---|---:|---:|---:|---|---|
| Smoke (primary) | `data/cdc_smoke.ndjson` | `5.04 MiB` (`5,282,173 B`) | `10,000` | `6,620` (`4,290` std / `1,561` gold / `769` plat) | `919` / `733` / `1,141` / `587` | `out/golden_smoke.json` (`600c5db2d36dceb72c593a4fb0421475c56fb5ad9ebcca5d18da85e1a8d2fdae`) |
| Smoke (alt config) | `data/cdc_smoke.ndjson` | `5.04 MiB` | `10,000` | `1,149` (`op=="c"`, `amt>=50000`, `vip`/`high`) | runtime-config proof | `out/golden_smoke_alt.json` (`ee465cd87bc8cde8a294a1e6e2d8d15722064f6a7ca436951d219ae2d087d051`) |
| Full 500k | `data/cdc_500k.ndjson` | `252.54 MiB` (`264,811,795 B`) | `500,000` | `328,144` (`212,623` std / `77,046` gold / `38,475` plat) | `47,183` / `37,558` / `57,340` / `29,775` | `out/golden_500k.json` (`fb8ce56f8ea6b1d77c55652b9e10ed203e63ac3fda8cbf0c55bbd6d7b4254297`) |

> Note: Intentional at-least-once redelivered duplicates (`6%`) always copy an identical earlier eligible event within a sliding window of `4,096` events, and non-duplicate keys `(source.table, after.id)` are monotonically unique per table. Consequently, both 1-thread and 4-thread pipelines using a `65,536`-entry sliding-window LRU/ring dedup cache produce the **exact same canonical sorted output set**.

## 2. Runtime Declarative Pipeline Config Spec (`config/pipeline.json` & `config/pipeline_alt.json`)

**Critical HN Fairness Rule**: `cdc-blood` MUST parse and execute the JSON pipeline config file at runtime (NEVER hardcode field names, filter thresholds, SSN mask prefixes, or tier labels in Blood source code!). To prove runtime configurability, `cdc-blood` MUST pass BOTH:
1. Primary pipeline: `config/pipeline.json` (matches `config/pipeline.yaml` & `config/pipeline_batched.yaml`) against `out/golden_smoke.json` and `out/golden_500k.json`.
2. Alternate pipeline: `config/pipeline_alt.json` (matches `config/pipeline_alt.yaml`: `op == "c"`, `after.amount_cents >= 50000`, prefix `"XXX-XX-"`, tiers `"vip"`/`"high"`) against `out/golden_smoke_alt.json` (`bin/cdc_tool verify -allow-alt`).

### Declarative JSON Config Schema (`version: 1`)

- `filters[]`: array of AND-ed predicates evaluated on each JSON event before dedup:
  - `{ "path": "<dot.path>", "op": "eq" | "neq", "value": "<str>" }`
  - `{ "path": "<dot.path>", "op": "not_null" }`
  - `{ "path": "<dot.path>", "op": "gte_i64" | "gt_i64" | "lte_i64" | "lt_i64" | "eq_i64", "value": <i64> }`
- `dedupe`: stateful sliding-window deduplication applied to events passing all filters:
  - `enabled`: `bool`
  - `window_cap`: `u64` (e.g., `65536`; exact bounded sliding-window eviction when full)
  - `key_paths`: array of dot-paths concatenated with `separator` (e.g. `["source.table", "after.id"]` with `":"` -> `"orders:1042"`)
- `outputs[]`: ordered list of output JSON object fields emitted per surviving record:
  - `copy_str`: extract string at `path` (properly JSON-escaped on output)
  - `copy_i64`: extract signed 64-bit integer at `path`
  - `sha256_hex`: compute lowercase 64-char hex **SHA-256** of UTF-8 string value at `path` (MUST be real cryptographic SHA-256 — verify with `std.crypto.sha256`!)
  - `redact_last4`: emit `prefix + last_4_bytes(str_at_path)` (if len < 4, emit `prefix + str_at_path`)
  - `tier_i64`: extract `i64` at `path`, test `rules[]` in order (`val >= rule.gte` -> emit `rule.tag`), else emit `default`

### Expected Output NDJSON Line Format (Primary Config)

```json
{"amount_cents":1671,"currency":"GBP","customer_id":"cust-092291","email_sha256":"f4d4344a05ad0ed8d4d8ccaca27e55b1a27d2ee228dbe9d593512409972817e2","event_op":"u","event_ts_ms":1700000000004,"record_id":1,"region":"eu-central-1","src_lsn":98000000000,"src_table":"invoices","ssn_redacted":"***-**-3619","tier":"standard"}
```

## 3. Fairness Rules & Baseline Measurements (Smoke Preliminary)

- **Give Redpanda Connect its fastest production tuning**: We provide BOTH `config/pipeline.yaml` (default unbuffered) AND `config/pipeline_batched.yaml` (`buffer.memory.batch_policy.count = 1024`), both using `lru` cache `cap: 65536`, `http.enabled: false`, `logger.level: ERROR`.
- **Same I/O boundary**: Both engines read the NDJSON file from disk and write transformed NDJSON lines to disk (no skipping file write or skipping JSON validation/SHA-256/dedup).
- **Recommended `cdc-blood` CLI interface**:
  ```bash
  cdc-blood run --config <pipeline.json> --input <in.ndjson> --output <out.ndjson> --threads <1|4> [--checkpoint <state.bin>] [--metrics-json <out.json>]
  ```
- **Preliminary Smoke Results (10k events / 5.04 MiB, busy machine during Round 2 compiles):**
  - Binary size: **`333.89 MiB`** (`350,113,952 B`)
  - Cold start (1-line input): **`537.3 ms`**, **`195.0 MiB` RSS**
  - Smoke 1t (`pipeline.yaml`): `1,598.6 ms` (`6,255 ev/s`, `3.15 MB/s`), peak RSS `210.3 MiB`
  - Smoke 4t (`pipeline.yaml`): `963.1 ms` (`10,383 ev/s`, `5.23 MB/s`), peak RSS `214.5 MiB`
  - Smoke 4t (`pipeline_batched.yaml`, `count=1024`): `916.6 ms` (`10,910 ev/s`, `5.50 MB/s`), peak RSS `254.1 MiB` (verified bit-exact `PASS` vs `out/golden_smoke.json`)

## 4. Verification & Quiet-Machine Runner Commands

```bash
# Verify any engine's output against primary golden oracle
./bin/cdc_tool verify -input <out.ndjson> -expected out/golden_smoke.json
./bin/cdc_tool verify -input <out.ndjson> -expected out/golden_500k.json

# Verify alternate runtime-config proof output
./bin/cdc_tool verify -allow-alt -input <out_alt.ndjson> -expected out/golden_smoke_alt.json

# One-command quiet-machine Redpanda Connect full 500k baseline (for independent verifier)
./scripts/run_quiet_baseline.sh out/quiet-baseline
```
