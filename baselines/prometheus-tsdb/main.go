package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/util/compression"
)

const (
	datasetMagic = "PTSDB001"
	gorillaMagic = "GXOR0001"
	datasetVer   = uint32(1)
)

// SplitMix64 deterministic PRNG so Blood and Go can reproduce identical streams if needed.
type splitMix64 struct {
	state uint64
}

func (s *splitMix64) next() uint64 {
	s.state += 0x9e3779b97f4a7c15
	z := s.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

type datasetHeader struct {
	NumSeries  uint32
	NumScrapes uint32
	BatchSize  uint32
	BaseTsMs   int64
	StepMs     int64
}

type sampleRec struct {
	SeriesID uint32
	TsMs     int64
	Val      float64
}

type loadedDataset struct {
	Header  datasetHeader
	Series  []labels.Labels
	Samples []sampleRec // length = NumScrapes * NumSeries
}

type procMem struct {
	VmRSSKiB uint64 `json:"vm_rss_kib"`
	VmHWMKiB uint64 `json:"vm_hwm_kib"`
	VmRSSMiB float64 `json:"vm_rss_mib"`
	VmHWMMiB float64 `json:"vm_hwm_mib"`
}

func readProcMem() procMem {
	var pm procMem
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return pm
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				pm.VmRSSKiB, _ = strconv.ParseUint(fields[1], 10, 64)
			}
		} else if strings.HasPrefix(line, "VmHWM:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				pm.VmHWMKiB, _ = strconv.ParseUint(fields[1], 10, 64)
			}
		}
	}
	pm.VmRSSMiB = float64(pm.VmRSSKiB) / 1024.0
	pm.VmHWMMiB = float64(pm.VmHWMKiB) / 1024.0
	return pm
}

func dirSizeBytes(root string) int64 {
	var total int64
	_ = filepath.Walk(root, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			total += info.Size()
		}
		return nil
	})
	return total
}

func percentileFloat(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func writeJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	if path == "" || path == "-" {
		_, err = os.Stdout.Write(b)
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}

func cmdGenerate(args []string) error {
	fs := flag.NewFlagSet("generate", flag.ExitOnError)
	outPath := fs.String("out", "prom_dataset.bin", "output binary dataset path")
	numSeries := fs.Int("series", 10000, "number of unique time series")
	numScrapes := fs.Int("scrapes", 50, "number of scrape intervals per series")
	batchSize := fs.Int("batch", 10000, "target samples per Commit batch")
	seed := fs.Uint64("seed", 42, "deterministic PRNG seed")
	baseTs := fs.Int64("base-ts", 1700000000000, "base timestamp in ms")
	stepMs := fs.Int64("step-ms", 15000, "scrape interval step in ms")
	_ = fs.Parse(args)

	if *numSeries <= 0 || *numScrapes <= 0 || *batchSize <= 0 {
		return errors.New("series, scrapes, and batch must be positive")
	}

	if err := os.MkdirAll(filepath.Dir(*outPath), 0o755); err != nil && filepath.Dir(*outPath) != "." {
		return err
	}
	f, err := os.Create(*outPath)
	if err != nil {
		return err
	}
	defer f.Close()
	bw := bufio.NewWriterSize(f, 4*1024*1024)

	// Header (40 bytes)
	var hdr [40]byte
	copy(hdr[0:8], datasetMagic)
	binary.LittleEndian.PutUint32(hdr[8:12], datasetVer)
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(*numSeries))
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(*numScrapes))
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(*batchSize))
	binary.LittleEndian.PutUint64(hdr[24:32], uint64(*baseTs))
	binary.LittleEndian.PutUint64(hdr[32:40], uint64(*stepMs))
	if _, err := bw.Write(hdr[:]); err != nil {
		return err
	}

	metrics := []string{
		"kafka_server_brokertopicmetrics_messagesin_total",
		"kafka_server_brokertopicmetrics_bytesin_total",
		"kafka_network_requestmetrics_totaltimems",
		"node_cpu_seconds_total",
	}
	clusters := []string{"prod-us-east", "prod-eu-west", "staging-us", "canary-ap"}
	envs := []string{"prod", "prod", "staging", "canary"}
	statuses := []string{"ok", "ok", "ok", "ok", "ok", "ok", "ok", "ok", "error", "timeout"} // 80/10/10
	topicPrefixes := []string{"orders", "payments", "clicks", "cdc-users", "cdc-inventory", "cdc-orders", "audit-log", "metrics"}

	// Track per-series metric kind and initial state for realistic time series generation.
	isCounter := make([]bool, *numSeries)
	curVals := make([]float64, *numSeries)
	rng := &splitMix64{state: *seed}

	var u16buf [2]byte
	writeStr := func(s string) error {
		binary.LittleEndian.PutUint16(u16buf[:], uint16(len(s)))
		if _, err := bw.Write(u16buf[:]); err != nil {
			return err
		}
		_, err := bw.WriteString(s)
		return err
	}

	// Section 1: Series Dictionary (8 labels per series, sorted lexicographically by name)
	for s := 0; s < *numSeries; s++ {
		mIdx := s % len(metrics)
		cIdx := (s / len(metrics)) % len(clusters)
		bIdx := (s / (len(metrics) * len(clusters))) % 16
		pIdx := (s / (len(metrics) * len(clusters) * 16)) % 32
		stIdx := (s / 7) % len(statuses)
		tGroup := s / (len(metrics) * len(clusters) * 16 * 32)
		tPrefix := topicPrefixes[(s/3)%len(topicPrefixes)]
		topic := fmt.Sprintf("%s-%d", tPrefix, tGroup)
		broker := fmt.Sprintf("broker-%d", bIdx)
		instance := fmt.Sprintf("10.0.%d.%d:9090", bIdx/4, bIdx%4)
		partition := fmt.Sprintf("p%d", pIdx)

		// Sorted lexicographically by label name:
		// __name__, broker, cluster, env, instance, partition, status, topic
		pairs := [8][2]string{
			{"__name__", metrics[mIdx]},
			{"broker", broker},
			{"cluster", clusters[cIdx]},
			{"env", envs[cIdx]},
			{"instance", instance},
			{"partition", partition},
			{"status", statuses[stIdx]},
			{"topic", topic},
		}
		binary.LittleEndian.PutUint16(u16buf[:], uint16(len(pairs)))
		if _, err := bw.Write(u16buf[:]); err != nil {
			return err
		}
		for _, kv := range pairs {
			if err := writeStr(kv[0]); err != nil {
				return err
			}
			if err := writeStr(kv[1]); err != nil {
				return err
			}
		}

		isCounter[s] = (mIdx != 2) // mIdx==2 is latency gauge
		if isCounter[s] {
			curVals[s] = float64(1000 + (rng.next() % 50000))
		} else {
			curVals[s] = 1.5 + float64(rng.next()%500)/100.0
		}
	}

	// Section 2: Scrape Samples (24 bytes each: u32 series_id, u32 pad, i64 ts_ms, f64 val)
	var sbuf [24]byte
	for t := 0; t < *numScrapes; t++ {
		scrapeBaseTs := *baseTs + int64(t)*(*stepMs)
		for s := 0; s < *numSeries; s++ {
			r := rng.next()
			jitter := int64(r%101) - 50 // [-50, +50] ms
			ts := scrapeBaseTs + jitter
			if isCounter[s] {
				// Occasional realistic counter reset on scrape mid-point for ~1/500 series
				if t == *numScrapes/2 && s%500 == 17 {
					curVals[s] = float64(r % 25)
				} else {
					delta := float64(1 + (r>>8)%500)
					if s%4 == 3 {
						// node_cpu_seconds_total fractional increments
						delta = float64(1+(r>>8)%1500) / 100.0
					}
					curVals[s] += delta
				}
			} else {
				// Gauge with realistic smooth drift + occasional tail spike
				noise := (float64(int64((r>>8)%201)-100) / 200.0)
				v := curVals[s] + noise
				if (r>>24)%100 == 0 {
					v += 25.0
				}
				if v < 0.1 {
					v = 0.5
				}
				curVals[s] = math.Round(v*1000.0) / 1000.0
			}
			binary.LittleEndian.PutUint32(sbuf[0:4], uint32(s))
			binary.LittleEndian.PutUint32(sbuf[4:8], 0)
			binary.LittleEndian.PutUint64(sbuf[8:16], uint64(ts))
			binary.LittleEndian.PutUint64(sbuf[16:24], math.Float64bits(curVals[s]))
			if _, err := bw.Write(sbuf[:]); err != nil {
				return err
			}
		}
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	st, _ := f.Stat()
	fmt.Printf("generated %s: series=%d scrapes=%d total_samples=%d batch=%d size_bytes=%d\n",
		*outPath, *numSeries, *numScrapes, (*numSeries)*(*numScrapes), *batchSize, st.Size())
	return nil
}

func loadDataset(path string, loadSamples bool) (*loadedDataset, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	br := bufio.NewReaderSize(f, 4*1024*1024)

	var hdr [40]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil {
		return nil, err
	}
	if string(hdr[0:8]) != datasetMagic {
		return nil, fmt.Errorf("bad dataset magic %q", string(hdr[0:8]))
	}
	ver := binary.LittleEndian.Uint32(hdr[8:12])
	if ver != datasetVer {
		return nil, fmt.Errorf("unsupported dataset version %d", ver)
	}
	dh := datasetHeader{
		NumSeries:  binary.LittleEndian.Uint32(hdr[12:16]),
		NumScrapes: binary.LittleEndian.Uint32(hdr[16:20]),
		BatchSize:  binary.LittleEndian.Uint32(hdr[20:24]),
		BaseTsMs:   int64(binary.LittleEndian.Uint64(hdr[24:32])),
		StepMs:     int64(binary.LittleEndian.Uint64(hdr[32:40])),
	}

	ds := &loadedDataset{
		Header: dh,
		Series: make([]labels.Labels, dh.NumSeries),
	}

	var u16buf [2]byte
	readStr := func(buf *[]byte) (string, error) {
		if _, err := io.ReadFull(br, u16buf[:]); err != nil {
			return "", err
		}
		n := int(binary.LittleEndian.Uint16(u16buf[:]))
		if cap(*buf) < n {
			*buf = make([]byte, n)
		}
		b := (*buf)[:n]
		if _, err := io.ReadFull(br, b); err != nil {
			return "", err
		}
		return string(b), nil
	}

	var tmp []byte
	var lb labels.ScratchBuilder
	for s := uint32(0); s < dh.NumSeries; s++ {
		if _, err := io.ReadFull(br, u16buf[:]); err != nil {
			return nil, err
		}
		nLabels := int(binary.LittleEndian.Uint16(u16buf[:]))
		lb.Reset()
		for i := 0; i < nLabels; i++ {
			k, err := readStr(&tmp)
			if err != nil {
				return nil, err
			}
			v, err := readStr(&tmp)
			if err != nil {
				return nil, err
			}
			lb.Add(k, v)
		}
		lb.Sort()
		ds.Series[s] = lb.Labels()
	}

	if loadSamples {
		total := uint64(dh.NumScrapes) * uint64(dh.NumSeries)
		ds.Samples = make([]sampleRec, total)
		var sbuf [24]byte
		for i := uint64(0); i < total; i++ {
			if _, err := io.ReadFull(br, sbuf[:]); err != nil {
				return nil, err
			}
			ds.Samples[i] = sampleRec{
				SeriesID: binary.LittleEndian.Uint32(sbuf[0:4]),
				TsMs:     int64(binary.LittleEndian.Uint64(sbuf[8:16])),
				Val:      math.Float64frombits(binary.LittleEndian.Uint64(sbuf[16:24])),
			}
		}
	}
	return ds, nil
}

func parseWALCompression(mode string) (compression.Type, error) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", "none", "false":
		return compression.None, nil
	case "snappy", "true":
		return compression.Snappy, nil
	default:
		return "", fmt.Errorf("invalid -wal-compress %q (expected none or snappy)", mode)
	}
}

func openTSDB(dbDir string, walCompress string) (*tsdb.DB, error) {
	cType, err := parseWALCompression(walCompress)
	if err != nil {
		return nil, err
	}
	opts := tsdb.DefaultOptions()
	opts.NoLockfile = true
	opts.WALCompression = cType
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return tsdb.Open(dbDir, logger, nil, opts, nil)
}

type ingestReport struct {
	Engine            string  `json:"engine"`
	PrometheusVersion string  `json:"prometheus_version"`
	GoVersion         string  `json:"go_version"`
	GOGC              string  `json:"gogc"`
	Workers           int     `json:"workers"`
	CacheRefs         bool    `json:"cache_refs"`
	WALCompression    string  `json:"wal_compression"`
	WALSync           string  `json:"wal_sync"`
	NumSeries         uint32  `json:"num_series"`
	NumScrapes        uint32  `json:"num_scrapes"`
	BatchSize         uint32  `json:"batch_size"`
	TotalSamples      uint64  `json:"total_samples"`
	ElapsedMs         float64 `json:"elapsed_ms"`
	SamplesPerSec     float64 `json:"samples_per_sec"`
	NumCommits        int     `json:"num_commits"`
	CommitP50Us       float64 `json:"commit_p50_us"`
	CommitP95Us       float64 `json:"commit_p95_us"`
	CommitP99Us       float64 `json:"commit_p99_us"`
	CommitP999Us      float64 `json:"commit_p999_us"`
	CommitMaxUs       float64 `json:"commit_max_us"`
	HeadNumSeries     uint64  `json:"head_num_series"`
	WALBytes          int64   `json:"wal_bytes"`
	SteadyMem         procMem `json:"steady_mem"`
	TSDBOnlyMem       procMem `json:"tsdb_only_mem"`
	TSDBOnlyHeapMiB   float64 `json:"tsdb_only_heap_mib"`
	GoHeapAllocMiB    float64 `json:"go_heap_alloc_mib"`
	GoHeapInuseMiB    float64 `json:"go_heap_inuse_mib"`
	GoNumGC           uint32  `json:"go_num_gc"`
	GoGCPauseTotalMs  float64 `json:"go_gc_pause_total_ms"`
}

func cmdIngest(args []string) error {
	fs := flag.NewFlagSet("ingest", flag.ExitOnError)
	dataPath := fs.String("data", "prom_dataset.bin", "input dataset path")
	dbDir := fs.String("db", "tsdb_data", "output TSDB directory (wiped before run)")
	workers := fs.Int("workers", 4, "concurrent ingestion workers")
	cacheRefs := fs.Bool("cache-refs", true, "cache SeriesRef after scrape 0 (matches Prometheus scrapeLoop)")
	walCompress := fs.String("wal-compress", "none", "WAL compression mode: none | snappy")
	outJSON := fs.String("out-json", "-", "JSON metrics output path")
	_ = fs.Parse(args)

	ds, err := loadDataset(*dataPath, true)
	if err != nil {
		return err
	}
	if err := os.RemoveAll(*dbDir); err != nil {
		return err
	}
	if err := os.MkdirAll(*dbDir, 0o755); err != nil {
		return err
	}

	db, err := openTSDB(*dbDir, *walCompress)
	if err != nil {
		return err
	}

	w := *workers
	if w < 1 {
		w = 1
	}
	numSeries := int(ds.Header.NumSeries)
	numScrapes := int(ds.Header.NumScrapes)
	batchPerWorker := int(ds.Header.BatchSize) / w
	if batchPerWorker < 1 {
		batchPerWorker = 1
	}

	// Partition series deterministically across workers so each series has a single monotonic writer.
	var mu sync.Mutex
	var allLatUs []float64
	var firstErr error
	var errOnce sync.Once

	runtime.GC()
	var msBefore runtime.MemStats
	runtime.ReadMemStats(&msBefore)

	start := time.Now()
	var wg sync.WaitGroup
	for wid := 0; wid < w; wid++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			ctx := context.Background()
			var refs []storage.SeriesRef
			if *cacheRefs {
				refs = make([]storage.SeriesRef, numSeries)
			}
			localLat := make([]float64, 0, (numScrapes*numSeries)/(w*batchPerWorker)+16)

			app := db.Appender(ctx)
			inBatch := 0

			commitBatch := func() error {
				c0 := time.Now()
				if err := app.Commit(); err != nil {
					return err
				}
				localLat = append(localLat, float64(time.Since(c0).Microseconds()))
				return nil
			}

			for t := 0; t < numScrapes; t++ {
				base := t * numSeries
				for s := workerID; s < numSeries; s += w {
					rec := ds.Samples[base+s]
					var ref storage.SeriesRef
					if *cacheRefs {
						ref = refs[s]
					}
					newRef, err := app.Append(ref, ds.Series[s], rec.TsMs, rec.Val)
					if err != nil {
						errOnce.Do(func() { firstErr = err })
						_ = app.Rollback()
						return
					}
					if *cacheRefs && ref == 0 {
						refs[s] = newRef
					}
					inBatch++
					if inBatch >= batchPerWorker {
						if err := commitBatch(); err != nil {
							errOnce.Do(func() { firstErr = err })
							return
						}
						app = db.Appender(ctx)
						inBatch = 0
					}
				}
			}
			if inBatch > 0 {
				if err := commitBatch(); err != nil {
					errOnce.Do(func() { firstErr = err })
					return
				}
			} else {
				_ = app.Rollback()
			}

			mu.Lock()
			allLatUs = append(allLatUs, localLat...)
			mu.Unlock()
		}(wid)
	}
	wg.Wait()
	elapsed := time.Since(start)
	if firstErr != nil {
		_ = db.Close()
		return firstErr
	}

	sort.Float64s(allLatUs)
	var msAfter runtime.MemStats
	runtime.ReadMemStats(&msAfter)
	pm := readProcMem()
	headSeries := db.Head().NumSeries()

	// Save dataset header metadata, then release input dataset buffers while DB stays open
	// so tsdb_only_mem reflects pure live TSDB memory without input-file buffer contamination.
	hdrNumSeries := ds.Header.NumSeries
	hdrNumScrapes := ds.Header.NumScrapes
	hdrBatchSize := ds.Header.BatchSize
	ds = nil
	runtime.GC()
	debug.FreeOSMemory()
	var msLive runtime.MemStats
	runtime.ReadMemStats(&msLive)
	tsdbOnlyPM := readProcMem()

	if err := db.Close(); err != nil {
		return err
	}

	walBytes := dirSizeBytes(filepath.Join(*dbDir, "wal"))
	gogc := os.Getenv("GOGC")
	if gogc == "" {
		gogc = "100(default)"
	}
	totalSamples := uint64(numSeries) * uint64(numScrapes)
	cType, _ := parseWALCompression(*walCompress)
	rep := ingestReport{
		Engine:            "prometheus-tsdb-go",
		PrometheusVersion: "v0.317.0 (v3.17.0)",
		GoVersion:         runtime.Version(),
		GOGC:              gogc,
		Workers:           w,
		CacheRefs:         *cacheRefs,
		WALCompression:    string(cType),
		WALSync:           "segment_rollover_and_close",
		NumSeries:         hdrNumSeries,
		NumScrapes:        hdrNumScrapes,
		BatchSize:         hdrBatchSize,
		TotalSamples:      totalSamples,
		ElapsedMs:         float64(elapsed.Microseconds()) / 1000.0,
		SamplesPerSec:     float64(totalSamples) / elapsed.Seconds(),
		NumCommits:        len(allLatUs),
		CommitP50Us:       percentileFloat(allLatUs, 0.50),
		CommitP95Us:       percentileFloat(allLatUs, 0.95),
		CommitP99Us:       percentileFloat(allLatUs, 0.99),
		CommitP999Us:      percentileFloat(allLatUs, 0.999),
		CommitMaxUs:       percentileFloat(allLatUs, 1.0),
		HeadNumSeries:     headSeries,
		WALBytes:          walBytes,
		SteadyMem:         pm,
		TSDBOnlyMem:       tsdbOnlyPM,
		TSDBOnlyHeapMiB:   float64(msLive.HeapAlloc) / (1024 * 1024),
		GoHeapAllocMiB:    float64(msAfter.HeapAlloc) / (1024 * 1024),
		GoHeapInuseMiB:    float64(msAfter.HeapInuse) / (1024 * 1024),
		GoNumGC:           msAfter.NumGC - msBefore.NumGC,
		GoGCPauseTotalMs:  float64(msAfter.PauseTotalNs-msBefore.PauseTotalNs) / 1e6,
	}
	return writeJSON(*outJSON, rep)
}

type replayReport struct {
	Engine            string  `json:"engine"`
	PrometheusVersion string  `json:"prometheus_version"`
	GOGC              string  `json:"gogc"`
	WALCompression    string  `json:"wal_compression"`
	WALBytes          int64   `json:"wal_bytes"`
	ReplayElapsedMs   float64 `json:"replay_elapsed_ms"`
	RecoveredSeries   uint64  `json:"recovered_series"`
	PostReplayMem     procMem `json:"post_replay_mem"`
	GoHeapAllocMiB    float64 `json:"go_heap_alloc_mib"`
	GoNumGC           uint32  `json:"go_num_gc"`
	GoGCPauseTotalMs  float64 `json:"go_gc_pause_total_ms"`
}

func cmdReplay(args []string) error {
	fs := flag.NewFlagSet("replay", flag.ExitOnError)
	dbDir := fs.String("db", "tsdb_data", "existing TSDB directory with WAL")
	walCompress := fs.String("wal-compress", "none", "match WAL compression mode: none | snappy")
	outJSON := fs.String("out-json", "-", "JSON metrics output path")
	_ = fs.Parse(args)

	walBytes := dirSizeBytes(filepath.Join(*dbDir, "wal"))
	var msBefore runtime.MemStats
	runtime.ReadMemStats(&msBefore)

	start := time.Now()
	db, err := openTSDB(*dbDir, *walCompress)
	if err != nil {
		return err
	}
	elapsed := time.Since(start)

	var msAfter runtime.MemStats
	runtime.ReadMemStats(&msAfter)
	pm := readProcMem()
	recSeries := db.Head().NumSeries()
	if err := db.Close(); err != nil {
		return err
	}

	gogc := os.Getenv("GOGC")
	if gogc == "" {
		gogc = "100(default)"
	}
	cType, _ := parseWALCompression(*walCompress)
	rep := replayReport{
		Engine:            "prometheus-tsdb-go",
		PrometheusVersion: "v0.317.0 (v3.17.0)",
		GOGC:              gogc,
		WALCompression:    string(cType),
		WALBytes:          walBytes,
		ReplayElapsedMs:   float64(elapsed.Microseconds()) / 1000.0,
		RecoveredSeries:   recSeries,
		PostReplayMem:     pm,
		GoHeapAllocMiB:    float64(msAfter.HeapAlloc) / (1024 * 1024),
		GoNumGC:           msAfter.NumGC - msBefore.NumGC,
		GoGCPauseTotalMs:  float64(msAfter.PauseTotalNs-msBefore.PauseTotalNs) / 1e6,
	}
	return writeJSON(*outJSON, rep)
}

type querySpec struct {
	Name     string
	MinT     int64
	MaxT     int64
	ComputeRate bool
	Matchers []*labels.Matcher
}

type queryResult struct {
	Name          string  `json:"name"`
	MatchedSeries uint64  `json:"matched_series"`
	TotalSamples  uint64  `json:"total_samples"`
	Sum           float64 `json:"sum"`
	Avg           float64 `json:"avg"`
	Min           float64 `json:"min"`
	Max           float64 `json:"max"`
	SumRate       float64 `json:"sum_rate"`
	MedianMs      float64 `json:"median_ms"`
	MinMs         float64 `json:"min_ms"`
	MaxMs         float64 `json:"max_ms"`
}

type queryReport struct {
	Engine            string        `json:"engine"`
	PrometheusVersion string        `json:"prometheus_version"`
	GOGC              string        `json:"gogc"`
	Iterations        int           `json:"iterations"`
	MinT              int64         `json:"mint"`
	MaxT              int64         `json:"maxt"`
	TotalSuiteMedMs   float64       `json:"total_suite_median_ms"`
	Mem               procMem       `json:"mem"`
	Queries           []queryResult `json:"queries"`
}

func mustMatcher(mt labels.MatchType, n, v string) *labels.Matcher {
	m, err := labels.NewMatcher(mt, n, v)
	if err != nil {
		panic(err)
	}
	return m
}

func runSingleQuery(ctx context.Context, db *tsdb.DB, qs querySpec) (queryResult, error) {
	q, err := db.Querier(qs.MinT, qs.MaxT)
	if err != nil {
		return queryResult{}, err
	}
	defer q.Close()

	ss := q.Select(ctx, false, nil, qs.Matchers...)
	var res queryResult
	res.Name = qs.Name
	res.Min = math.Inf(1)
	res.Max = math.Inf(-1)

	var it chunkenc.Iterator
	for ss.Next() {
		series := ss.At()
		it = series.Iterator(it)
		var firstTs, lastTs int64
		var prevVal float64
		var seriesIncrease float64
		seriesSamples := uint64(0)

		for it.Next() == chunkenc.ValFloat {
			ts, val := it.At()
			if ts < qs.MinT || ts > qs.MaxT {
				continue
			}
			if seriesSamples == 0 {
				firstTs = ts
			} else if qs.ComputeRate {
				if val >= prevVal {
					seriesIncrease += val - prevVal
				} else {
					// Counter reset: Prometheus semantics add the post-reset value.
					seriesIncrease += val
				}
			}
			lastTs = ts
			prevVal = val
			seriesSamples++

			res.TotalSamples++
			res.Sum += val
			if val < res.Min {
				res.Min = val
			}
			if val > res.Max {
				res.Max = val
			}
		}
		if err := it.Err(); err != nil {
			return queryResult{}, err
		}
		if seriesSamples > 0 {
			res.MatchedSeries++
			if qs.ComputeRate && seriesSamples >= 2 && lastTs > firstTs {
				dtSec := float64(lastTs-firstTs) / 1000.0
				res.SumRate += seriesIncrease / dtSec
			}
		}
	}
	if err := ss.Err(); err != nil {
		return queryResult{}, err
	}
	if res.TotalSamples > 0 {
		res.Avg = res.Sum / float64(res.TotalSamples)
	} else {
		res.Min = 0
		res.Max = 0
	}
	return res, nil
}

func cmdQuery(args []string) error {
	fs := flag.NewFlagSet("query", flag.ExitOnError)
	dbDir := fs.String("db", "tsdb_data", "TSDB directory")
	dataPath := fs.String("data", "prom_dataset.bin", "dataset path (for header/series0 metadata)")
	iters := fs.Int("iters", 5, "timed iterations per query")
	walCompress := fs.String("wal-compress", "none", "match WAL compression mode: none | snappy")
	outJSON := fs.String("out-json", "-", "benchmark JSON output path")
	goldenJSON := fs.String("golden", "", "optional golden results JSON output path")
	_ = fs.Parse(args)

	ds, err := loadDataset(*dataPath, false)
	if err != nil {
		return err
	}
	db, err := openTSDB(*dbDir, *walCompress)
	if err != nil {
		return err
	}
	defer db.Close()

	mint := ds.Header.BaseTsMs - 1000
	maxt := ds.Header.BaseTsMs + int64(ds.Header.NumScrapes)*ds.Header.StepMs + 1000
	q6Min := ds.Header.BaseTsMs + int64(ds.Header.NumScrapes/4)*ds.Header.StepMs
	q6Max := ds.Header.BaseTsMs + int64((ds.Header.NumScrapes*3)/4)*ds.Header.StepMs

	// Exact matchers for series 0
	s0Matchers := make([]*labels.Matcher, 0, 8)
	ds.Series[0].Range(func(l labels.Label) {
		s0Matchers = append(s0Matchers, mustMatcher(labels.MatchEqual, l.Name, l.Value))
	})

	specs := []querySpec{
		{
			Name:        "q1_single_series",
			MinT:        mint,
			MaxT:        maxt,
			ComputeRate: true,
			Matchers:    s0Matchers,
		},
		{
			Name:     "q2_prod_errors",
			MinT:     mint,
			MaxT:     maxt,
			Matchers: []*labels.Matcher{mustMatcher(labels.MatchEqual, "env", "prod"), mustMatcher(labels.MatchEqual, "status", "error")},
		},
		{
			Name:        "q3_kafka_messages_rate",
			MinT:        mint,
			MaxT:        maxt,
			ComputeRate: true,
			Matchers:    []*labels.Matcher{mustMatcher(labels.MatchEqual, "__name__", "kafka_server_brokertopicmetrics_messagesin_total"), mustMatcher(labels.MatchEqual, "env", "prod")},
		},
		{
			Name:     "q4_regex_cdc_topics",
			MinT:     mint,
			MaxT:     maxt,
			Matchers: []*labels.Matcher{mustMatcher(labels.MatchRegexp, "topic", "cdc-.*"), mustMatcher(labels.MatchNotEqual, "status", "ok")},
		},
		{
			Name:     "q5_high_fanout_cluster",
			MinT:     mint,
			MaxT:     maxt,
			Matchers: []*labels.Matcher{mustMatcher(labels.MatchEqual, "cluster", "prod-us-east"), mustMatcher(labels.MatchEqual, "__name__", "kafka_network_requestmetrics_totaltimems")},
		},
		{
			Name:     "q6_half_window_range",
			MinT:     q6Min,
			MaxT:     q6Max,
			Matchers: []*labels.Matcher{mustMatcher(labels.MatchEqual, "env", "prod"), mustMatcher(labels.MatchEqual, "broker", "broker-0")},
		},
	}

	ctx := context.Background()
	// Warmup pass
	for _, sp := range specs {
		if _, err := runSingleQuery(ctx, db, sp); err != nil {
			return err
		}
	}

	results := make([]queryResult, len(specs))
	suiteTimes := make([]float64, *iters)
	perQueryTimes := make([][]float64, len(specs))
	for i := range specs {
		perQueryTimes[i] = make([]float64, *iters)
	}

	for it := 0; it < *iters; it++ {
		suiteStart := time.Now()
		for i, sp := range specs {
			t0 := time.Now()
			res, err := runSingleQuery(ctx, db, sp)
			if err != nil {
				return err
			}
			ms := float64(time.Since(t0).Microseconds()) / 1000.0
			perQueryTimes[i][it] = ms
			results[i] = res
		}
		suiteTimes[it] = float64(time.Since(suiteStart).Microseconds()) / 1000.0
	}

	sort.Float64s(suiteTimes)
	for i := range specs {
		sort.Float64s(perQueryTimes[i])
		results[i].MedianMs = percentileFloat(perQueryTimes[i], 0.50)
		results[i].MinMs = perQueryTimes[i][0]
		results[i].MaxMs = perQueryTimes[i][len(perQueryTimes[i])-1]
	}

	gogc := os.Getenv("GOGC")
	if gogc == "" {
		gogc = "100(default)"
	}
	rep := queryReport{
		Engine:            "prometheus-tsdb-go",
		PrometheusVersion: "v0.317.0 (v3.17.0)",
		GOGC:              gogc,
		Iterations:        *iters,
		MinT:              mint,
		MaxT:              maxt,
		TotalSuiteMedMs:   percentileFloat(suiteTimes, 0.50),
		Mem:               readProcMem(),
		Queries:           results,
	}

	if *goldenJSON != "" {
		if err := writeJSON(*goldenJSON, rep); err != nil {
			return err
		}
	}
	return writeJSON(*outJSON, rep)
}

func cmdVerifyGorilla(args []string) error {
	fs := flag.NewFlagSet("verify-gorilla", flag.ExitOnError)
	inPath := fs.String("input", "", "GXOR0001 binary chunks file produced by Blood")
	selfTest := fs.Bool("self-test", false, "generate synthetic XOR chunks via upstream chunkenc and verify")
	_ = fs.Parse(args)

	if *selfTest {
		tmp := filepath.Join(os.TempDir(), "gxor_selftest.bin")
		f, err := os.Create(tmp)
		if err != nil {
			return err
		}
		var hdr [12]byte
		copy(hdr[0:8], gorillaMagic)
		binary.LittleEndian.PutUint32(hdr[8:12], 3)
		_, _ = f.Write(hdr[:])

		rng := &splitMix64{state: 12345}
		for c := 0; c < 3; c++ {
			xc := chunkenc.NewXORChunk()
			app, _ := xc.Appender()
			n := 120
			ts := int64(1700000000000)
			val := 42.5
			tsList := make([]int64, n)
			valList := make([]float64, n)
			for i := 0; i < n; i++ {
				ts += 15000 + int64(rng.next()%41) - 20
				if c == 0 {
					val += float64(1 + rng.next()%100)
				} else if c == 1 {
					val = math.Sin(float64(i)*0.1) * 100.0
				} else {
					val = 123.456 // constant gauge
				}
				app.Append(0, ts, val)
				tsList[i] = ts
				valList[i] = val
			}
			raw := xc.Bytes()
			var u32 [4]byte
			binary.LittleEndian.PutUint32(u32[:], uint32(len(raw)))
			_, _ = f.Write(u32[:])
			_, _ = f.Write(raw)
			binary.LittleEndian.PutUint32(u32[:], uint32(n))
			_, _ = f.Write(u32[:])
			var pair [16]byte
			for i := 0; i < n; i++ {
				binary.LittleEndian.PutUint64(pair[0:8], uint64(tsList[i]))
				binary.LittleEndian.PutUint64(pair[8:16], math.Float64bits(valList[i]))
				_, _ = f.Write(pair[:])
			}
		}
		_ = f.Close()
		defer os.Remove(tmp)
		*inPath = tmp
	}

	if *inPath == "" {
		return errors.New("pass -input <chunks.bin> or -self-test")
	}
	f, err := os.Open(*inPath)
	if err != nil {
		return err
	}
	defer f.Close()
	br := bufio.NewReader(f)

	var hdr [12]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil {
		return err
	}
	if string(hdr[0:8]) != gorillaMagic {
		return fmt.Errorf("bad magic %q, expected %q", string(hdr[0:8]), gorillaMagic)
	}
	numChunks := binary.LittleEndian.Uint32(hdr[8:12])
	totalSamples := uint64(0)
	var u32 [4]byte
	var pair [16]byte

	for c := uint32(0); c < numChunks; c++ {
		if _, err := io.ReadFull(br, u32[:]); err != nil {
			return err
		}
		rawLen := binary.LittleEndian.Uint32(u32[:])
		raw := make([]byte, rawLen)
		if _, err := io.ReadFull(br, raw); err != nil {
			return err
		}
		if _, err := io.ReadFull(br, u32[:]); err != nil {
			return err
		}
		expectedCount := binary.LittleEndian.Uint32(u32[:])

		chk, err := chunkenc.FromData(chunkenc.EncXOR, raw)
		if err != nil {
			return fmt.Errorf("chunk %d: FromData failed: %w", c, err)
		}
		it := chk.Iterator(nil)
		for i := uint32(0); i < expectedCount; i++ {
			if _, err := io.ReadFull(br, pair[:]); err != nil {
				return err
			}
			expTs := int64(binary.LittleEndian.Uint64(pair[0:8]))
			expBits := binary.LittleEndian.Uint64(pair[8:16])

			if it.Next() != chunkenc.ValFloat {
				return fmt.Errorf("chunk %d sample %d: premature EOF (err=%v)", c, i, it.Err())
			}
			gotTs, gotVal := it.At()
			gotBits := math.Float64bits(gotVal)
			if gotTs != expTs || gotBits != expBits {
				return fmt.Errorf("chunk %d sample %d mismatch: got (ts=%d, val=%g bits=%#x), want (ts=%d, val=%g bits=%#x)",
					c, i, gotTs, gotVal, gotBits, expTs, math.Float64frombits(expBits), expBits)
			}
			totalSamples++
		}
		if it.Next() != chunkenc.ValNone {
			return fmt.Errorf("chunk %d: extra unexpected samples beyond %d", c, expectedCount)
		}
		if err := it.Err(); err != nil {
			return fmt.Errorf("chunk %d: iterator error: %w", c, err)
		}
	}

	fmt.Printf("PASS: verified %d Gorilla XOR chunks (%d samples) bit-for-bit with upstream chunkenc.FromData\n",
		numChunks, totalSamples)
	return nil
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "usage: %s <generate|ingest|replay|query|verify-gorilla> [flags]\n", os.Args[0])
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "generate":
		err = cmdGenerate(os.Args[2:])
	case "ingest":
		err = cmdIngest(os.Args[2:])
	case "replay":
		err = cmdReplay(os.Args[2:])
	case "query":
		err = cmdQuery(os.Args[2:])
	case "verify-gorilla":
		err = cmdVerifyGorilla(os.Args[2:])
	default:
		err = fmt.Errorf("unknown subcommand %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}
