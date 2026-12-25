# Prometheus TSDB Baseline (`v3.17.0` / Go module `v0.317.0`) & Binary Specs

This directory contains the unmodified upstream Go Prometheus TSDB baseline CLI (`bin/bench_prom_tsdb`) built against `github.com/prometheus/prometheus@v0.317.0`, deterministic full-scale datasets, golden query oracles, and the quiet-machine baseline runner.

## 1. Apples-to-Apples Fairness Audit (`github.com/prometheus/prometheus/tsdb` `v0.317.0`)

Verified directly against upstream `tsdb/db.go` and `tsdb/wlog/wlog.go`:

1. **WAL Compression (`-wal-compress=none|snappy`)**:
   - `tsdb.DefaultOptions().WALCompression` defaults to `compression.None` (`"none"`), while Prometheus server CLI enables Snappy (`"snappy"`).
   - `bench_prom_tsdb` exposes `-wal-compress=none|snappy` (default `none`) on `ingest`, `replay`, and `query` and records `"wal_compression"` in every JSON output.
   - **Fairness rule**: Always compare Go TSDB and Blood TSDB with the **exact same WAL compression setting** (`none` vs `none` primary, and `snappy` vs `snappy` if Blood implements Snappy WAL).
2. **WAL Sync / Durability Semantics (`wlog.go`)**:
   - During `Appender.Commit()`, upstream `wlog.WL.Log()` writes 32 KiB pages into the OS page cache (**no `fsync` per Commit**).
   - Upstream `wlog` calls `fsync()` **only on 128 MiB WAL segment rollover (`NextSegmentSync`) and on `db.Close()`**.
   - **Fairness rule**: In the primary apples-to-apples head-to-head run against unmodified Go `tsdb`, Blood TSDB MUST use identical durability (`--wal-sync=none` during Commit + `fdatasync` on segment rollover & `close`). Blood's `--wal-sync=fsync` per-commit mode should be reported separately as an additional durability-cost measurement, never mixed with Go's page-cache Commit timing.
3. **Chunk Encoding (`FloatChunkEncoding`)**:
   - `tsdb.DefaultOptions().FloatChunkEncoding` is `chunkenc.EncXOR` (120 samples/chunk, Gorilla XOR + delta-of-delta). Both `full_100k.bin` (60 scrapes/series) and `full_250k.bin` (24 scrapes/series) stay cleanly under 120 samples/chunk so all chunks live in-memory in the Head block without m-mapped chunk rollover confounders.
4. **SeriesRef Caching (`-cache-refs=true|false`)**:
   - `-cache-refs=true` matches Prometheus's real `scrapeLoop` (full label lookup + posting index insert on scrape 0, cached `SeriesRef` thereafter).
   - `-cache-refs=false` matches stateless Remote Write (full label hash lookup on every sample).
   - Our quiet-machine script benchmarks BOTH so there is zero ambiguity.
5. **Go GC Sensitivity (`GOGC=50`, `100`, `200`)**:
   - The quiet-machine script runs Go TSDB at `GOGC=50` (lower RSS), `GOGC=100` (default), and `GOGC=200` (higher throughput) so Blood's simultaneous RSS + throughput + p99.9 wins cannot be dismissed as untuned Go GC.

## 2. Shared Binary Input Dataset Format (`PTSDB001`)

Both Go `bench_prom_tsdb` and Blood TSDB ingest the exact same pre-generated binary file (excluding dataset generation from timing):

```text
Header (40 bytes, little-endian):
  [0..8]   magic        = "PTSDB001"
  [8..12]  version      = u32(1)
  [12..16] num_series   = u32(S)
  [16..20] num_scrapes  = u32(T)
  [20..24] batch_size   = u32(B)   # target samples per Commit batch
  [24..32] base_ts_ms   = i64      # default 1700000000000
  [32..40] step_ms      = i64      # default 15000 (15s)

Section 1: Series Dictionary (S entries, series_id = 0..S-1):
  Repeat S times:
    num_labels: u16 (always 8, sorted lexicographically by name)
    Repeat num_labels times:
      name_len: u16
      name:     [name_len]u8 (UTF-8)
      val_len:  u16
      val:      [val_len]u8  (UTF-8)

Section 2: Scrape Samples (T * S entries, grouped by scrape t=0..T-1, then s=0..S-1):
  Each record is 24 bytes (fixed stride, little-endian):
    [0..4]   series_id    = u32
    [4..8]   pad          = u32(0)
    [8..16]  timestamp_ms = i64
    [16..24] value        = f64 (IEEE-754 little-endian)
```

Labels per series (8 sorted labels): `__name__`, `broker`, `cluster`, `env`, `instance`, `partition`, `status`, `topic`.

### Pre-Generated Deterministic Datasets & Golden Oracles

| Dataset | Path | Shape | Samples | Golden Query Oracle |
|---|---|---|---:|---|
| Smoke | `data/smoke.bin` | 2,000 series x 20 scrapes (batch 2,000, seed 42) | 40,000 | `out/smoke_golden.json` |
| Full 100k | `data/full_100k.bin` | 100,000 series x 60 scrapes (batch 10,000, seed 42) | 6,000,000 | `out/golden_100k.json` |
| Full 250k | `data/full_250k.bin` | 250,000 series x 24 scrapes (batch 10,000, seed 42) | 6,000,000 | `out/golden_250k.json` |
| Full 500k | `data/full_500k.bin` | 500,000 series x 20 scrapes (batch 10,000, seed 42, 315 MiB) | 10,000,000 | `out/golden_500k.json` |

## 3. Gorilla XOR Verification File Format (`GXOR0001`)

To prove Blood's Gorilla XOR chunk encoder is 100% bit-exact with Prometheus `chunkenc.EncXOR`, Blood writes chunks in this format and verifies them via `bin/bench_prom_tsdb verify-gorilla -input <chunks.bin>` (calling upstream `chunkenc.FromData(chunkenc.EncXOR, raw)`):

```text
Header (12 bytes, little-endian):
  [0..8]   magic       = "GXOR0001"
  [8..12]  num_chunks  = u32(N)

Repeat N times:
  chunk_bytes_len: u32
  chunk_bytes:     [chunk_bytes_len]u8  # exact Prometheus EncXOR byte layout
  expected_count:  u32(M)
  Repeat M times (16 bytes each):
    timestamp_ms:  i64 (little-endian)
    value:         f64 (IEEE-754 little-endian)
```

## 4. Canonical 6-Query Equivalence Suite

Time bounds: `mint = base_ts_ms - 1000`, `maxt = base_ts_ms + num_scrapes * step_ms + 1000`.
For `q6_half_window_range`: `q6_min = base_ts_ms + (num_scrapes/4)*step_ms`, `q6_max = base_ts_ms + (num_scrapes*3/4)*step_ms`.

1. `q1_single_series`: exact equality on all 8 labels of `series_id == 0` over `[mint, maxt]` (+ counter `rate`)
2. `q2_prod_errors`: `env="prod"`, `status="error"` over `[mint, maxt]`
3. `q3_kafka_messages_rate`: `__name__="kafka_server_brokertopicmetrics_messagesin_total"`, `env="prod"` over `[mint, maxt]` (+ sum of per-series counter `rate` with Prometheus counter-reset semantics: if `val < prev`, add `val`, else add `val - prev`, divided by `(last_ts - first_ts) / 1000.0`)
4. `q4_regex_cdc_topics`: `topic=~"cdc-.*"`, `status!="ok"` over `[mint, maxt]`
5. `q5_high_fanout_cluster`: `cluster="prod-us-east"`, `__name__="kafka_network_requestmetrics_totaltimems"` over `[mint, maxt]`
6. `q6_half_window_range`: `env="prod"`, `broker="broker-0"` over `[q6_min, q6_max]`

## 5. Usage & Quiet-Machine Runner

```bash
# Single command examples
./bin/bench_prom_tsdb ingest -data data/full_100k.bin -db work/db -workers 4 -cache-refs=true -wal-compress=none -out-json out/ingest.json
./bin/bench_prom_tsdb replay -db work/db -wal-compress=none -out-json out/replay.json
./bin/bench_prom_tsdb query -db work/db -data data/full_100k.bin -iters 5 -wal-compress=none -out-json out/query.json -golden out/golden.json
./bin/bench_prom_tsdb verify-gorilla -input /path/to/blood_xor_chunks.bin

# One-command quiet-machine full baseline (for independent verifier)
./scripts/run_quiet_baseline.sh out/quiet-baseline 0-3 4
```
