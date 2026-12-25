package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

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

type genStats struct {
	OutPath               string `json:"out_path"`
	TotalInputEvents      int    `json:"total_input_events"`
	InputBytes            int64  `json:"input_bytes"`
	Seed                  uint64 `json:"seed"`
	DupPct                int    `json:"dup_pct"`
	DupWindow             int    `json:"dup_window"`
	DroppedOpR            int    `json:"dropped_op_r"`
	DroppedOpD            int    `json:"dropped_op_d"`
	DroppedLowAmount      int    `json:"dropped_low_amount"`
	DroppedDuplicates     int    `json:"dropped_duplicates"`
	ExpectedOutputEvents  int    `json:"expected_output_events"`
	ExpectedTierStandard  int    `json:"expected_tier_standard"`
	ExpectedTierGold      int    `json:"expected_tier_gold"`
	ExpectedTierPlatinum  int    `json:"expected_tier_platinum"`
	ExpectedTotalAmtCents int64  `json:"expected_total_amount_cents"`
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
	outPath := fs.String("out", "data/cdc_smoke.ndjson", "output Debezium CDC NDJSON file")
	statsOut := fs.String("stats-out", "", "optional JSON stats output path")
	events := fs.Int("events", 10000, "number of input Debezium CDC events")
	seed := fs.Uint64("seed", 42, "deterministic PRNG seed")
	dupPct := fs.Int("dup-pct", 6, "percentage of events that are redelivered duplicates within dup-window")
	dupWindow := fs.Int("dup-window", 4096, "max sliding-window distance for duplicate redelivery")
	_ = fs.Parse(args)

	if err := os.MkdirAll(filepath.Dir(*outPath), 0o755); err != nil && filepath.Dir(*outPath) != "." {
		return err
	}
	f, err := os.Create(*outPath)
	if err != nil {
		return err
	}
	defer f.Close()
	bw := bufio.NewWriterSize(f, 4*1024*1024)

	tables := []string{"orders", "payments", "refunds", "invoices"}
	currencies := []string{"USD", "EUR", "GBP", "INR"}
	regions := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-south-1"}
	statuses := []string{"settled", "authorized", "captured", "pending_review"}

	rng := &splitMix64{state: *seed}
	var tableSeq [4]int64
	recentEligible := make([]string, 0, *dupWindow)
	ringPos := 0

	var st genStats
	st.OutPath = *outPath
	st.TotalInputEvents = *events
	st.Seed = *seed
	st.DupPct = *dupPct
	st.DupWindow = *dupWindow

	baseTs := int64(1700000000000)
	baseLSN := int64(98000000000)

	var sb strings.Builder
	sb.Grow(1024)

	for i := 0; i < *events; i++ {
		r := rng.next()

		// Intentional at-least-once duplicate redelivery of an eligible event within dup-window.
		if len(recentEligible) > 0 && int(r%100) < *dupPct {
			pick := int((r >> 8) % uint64(len(recentEligible)))
			line := recentEligible[pick]
			if _, err := bw.WriteString(line); err != nil {
				return err
			}
			st.DroppedDuplicates++
			continue
		}

		// Operation distribution: 10% 'r' (snapshot), 8% 'd' (delete), 52% 'c' (insert), 30% 'u' (update)
		opDraw := int((r >> 8) % 100)
		var op string
		switch {
		case opDraw < 10:
			op = "r"
		case opDraw < 18:
			op = "d"
		case opDraw < 70:
			op = "c"
		default:
			op = "u"
		}

		tIdx := int((r >> 16) % 4)
		table := tables[tIdx]
		tableSeq[tIdx]++
		recID := tableSeq[tIdx]

		tsMs := baseTs + int64(i)*3 + int64((r>>24)%5)
		lsn := baseLSN + int64(i)*128
		txID := int64(500000 + (i / 4))

		r2 := rng.next()
		custNum := int(r2 % 200000)
		curr := currencies[(r2>>20)%4]
		reg := regions[(r2>>24)%4]
		status := statuses[(r2>>28)%4]
		ssnA := 100 + int((r2>>32)%900)
		ssnB := 10 + int((r2>>42)%90)
		ssnC := 1000 + int((r2>>50)%9000)

		// Amount distribution: 15% < 1000, 55% standard [1000..24999], 20% gold [25000..99999], 10% platinum [100000..500000]
		r3 := rng.next()
		amtDraw := int(r3 % 100)
		var amtCents int64
		switch {
		case amtDraw < 15:
			amtCents = 50 + int64((r3>>8)%950)
		case amtDraw < 70:
			amtCents = 1000 + int64((r3>>8)%24000)
		case amtDraw < 90:
			amtCents = 25000 + int64((r3>>8)%75000)
		default:
			amtCents = 100000 + int64((r3>>8)%400001)
		}

		sb.Reset()
		sb.WriteString(`{"schema_ver":1,"op":"`)
		sb.WriteString(op)
		sb.WriteString(`","ts_ms":`)
		fmt.Fprintf(&sb, "%d", tsMs)
		sb.WriteString(`,"source":{"db":"payments_prod","schema":"public","table":"`)
		sb.WriteString(table)
		fmt.Fprintf(&sb, `","lsn":%d,"txId":%d},"before":`, lsn, txID)

		if op == "u" || op == "d" {
			prevAmt := amtCents - 500
			if prevAmt < 10 {
				prevAmt = 10
			}
			fmt.Fprintf(&sb, `{"id":%d,"customer_id":"cust-%06d","email":"user%06d@corp-%d.example.com","ssn":"%03d-%02d-%04d","currency":"%s","amount_cents":%d,"region":"%s","status":"pending","note":"previous-state-cdc-envelope-padding-metadata-row-%08d"}`,
				recID, custNum, custNum, custNum%32, ssnA, ssnB, ssnC, curr, prevAmt, reg, i)
		} else {
			sb.WriteString("null")
		}

		sb.WriteString(`,"after":`)
		if op == "d" {
			sb.WriteString("null}\n")
			st.DroppedOpD++
		} else {
			fmt.Fprintf(&sb, `{"id":%d,"customer_id":"cust-%06d","email":"user%06d@corp-%d.example.com","ssn":"%03d-%02d-%04d","currency":"%s","amount_cents":%d,"region":"%s","status":"%s","note":"debezium-pg-wal-change-event-payload-context-partition-%02d-seq-%08d-merchant-settlement-audit"}}`,
				recID, custNum, custNum, custNum%32, ssnA, ssnB, ssnC, curr, amtCents, reg, status, i%32, i)
			sb.WriteByte('\n')

			if op == "r" {
				st.DroppedOpR++
			} else if amtCents < 1000 {
				st.DroppedLowAmount++
			} else {
				st.ExpectedOutputEvents++
				st.ExpectedTotalAmtCents += amtCents
				switch {
				case amtCents >= 100000:
					st.ExpectedTierPlatinum++
				case amtCents >= 25000:
					st.ExpectedTierGold++
				default:
					st.ExpectedTierStandard++
				}
				lineCopy := sb.String()
				if len(recentEligible) < *dupWindow {
					recentEligible = append(recentEligible, lineCopy)
				} else {
					recentEligible[ringPos] = lineCopy
					ringPos = (ringPos + 1) % *dupWindow
				}
			}
		}

		if _, err := bw.WriteString(sb.String()); err != nil {
			return err
		}
	}

	if err := bw.Flush(); err != nil {
		return err
	}
	fi, _ := f.Stat()
	st.InputBytes = fi.Size()
	if *statsOut != "" {
		if err := writeJSON(*statsOut, st); err != nil {
			return err
		}
	}
	return writeJSON("-", st)
}

type outRecord struct {
	AmountCents int64  `json:"amount_cents"`
	Currency    string `json:"currency"`
	CustomerID  string `json:"customer_id"`
	EmailSHA256 string `json:"email_sha256"`
	EventOp     string `json:"event_op"`
	EventTsMs   int64  `json:"event_ts_ms"`
	RecordID    int64  `json:"record_id"`
	Region      string `json:"region"`
	SrcLSN      int64  `json:"src_lsn"`
	SrcTable    string `json:"src_table"`
	SSNRedacted string `json:"ssn_redacted"`
	Tier        string `json:"tier"`
}

type goldenReport struct {
	InputPath             string `json:"input_path"`
	LineCount             int    `json:"line_count"`
	TierStandard          int    `json:"tier_standard"`
	TierGold              int    `json:"tier_gold"`
	TierPlatinum          int    `json:"tier_platinum"`
	TotalAmountCents      int64  `json:"total_amount_cents"`
	OrderedSHA256         string `json:"ordered_sha256"`
	CanonicalSortedSHA256 string `json:"canonical_sorted_sha256"`
}

func cmdVerify(args []string) error {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	inPath := fs.String("input", "", "NDJSON output file produced by Redpanda Connect or cdc-blood")
	expectedPath := fs.String("expected", "", "optional golden JSON file to assert bit-exact parity against")
	outGolden := fs.String("out-golden", "", "optional path to write golden JSON summary")
	strictOrder := fs.Bool("strict-order", false, "also require ordered_sha256 match")
	allowAlt := fs.Bool("allow-alt", false, "allow alternate pipeline tier tags / SSN prefixes")
	_ = fs.Parse(args)

	if *inPath == "" {
		return errors.New("missing -input")
	}
	f, err := os.Open(*inPath)
	if err != nil {
		return err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1024*1024), 16*1024*1024)

	var rep goldenReport
	rep.InputPath = *inPath
	ordHash := sha256.New()
	canonLines := make([]string, 0, 65536)

	lineNo := 0
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		lineNo++
		var rec outRecord
		dec := json.NewDecoder(strings.NewReader(line))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&rec); err != nil {
			return fmt.Errorf("line %d: decode failed: %w (raw=%s)", lineNo, err, line)
		}
		if len(rec.EmailSHA256) != 64 {
			return fmt.Errorf("line %d: email_sha256 len=%d != 64", lineNo, len(rec.EmailSHA256))
		}
		if !*allowAlt {
			if rec.EventOp != "c" && rec.EventOp != "u" {
				return fmt.Errorf("line %d: invalid event_op %q", lineNo, rec.EventOp)
			}
			if rec.AmountCents < 1000 {
				return fmt.Errorf("line %d: amount_cents=%d < 1000", lineNo, rec.AmountCents)
			}
			if !strings.HasPrefix(rec.SSNRedacted, "***-**-") || len(rec.SSNRedacted) != 11 {
				return fmt.Errorf("line %d: bad ssn_redacted %q", lineNo, rec.SSNRedacted)
			}
			switch rec.Tier {
			case "standard":
				rep.TierStandard++
			case "gold":
				rep.TierGold++
			case "platinum":
				rep.TierPlatinum++
			default:
				return fmt.Errorf("line %d: invalid tier %q", lineNo, rec.Tier)
			}
		} else {
			if rec.Tier == "" || rec.SSNRedacted == "" {
				return fmt.Errorf("line %d: empty tier or ssn_redacted", lineNo)
			}
		}
		rep.TotalAmountCents += rec.AmountCents

		canonBytes, err := json.Marshal(rec)
		if err != nil {
			return err
		}
		canonStr := string(canonBytes)
		ordHash.Write(canonBytes)
		ordHash.Write([]byte{'\n'})
		canonLines = append(canonLines, canonStr)
	}
	if err := sc.Err(); err != nil {
		return err
	}

	rep.LineCount = len(canonLines)
	rep.OrderedSHA256 = hex.EncodeToString(ordHash.Sum(nil))

	sort.Strings(canonLines)
	sortedHash := sha256.New()
	for _, cl := range canonLines {
		sortedHash.Write([]byte(cl))
		sortedHash.Write([]byte{'\n'})
	}
	rep.CanonicalSortedSHA256 = hex.EncodeToString(sortedHash.Sum(nil))

	if *outGolden != "" {
		if err := writeJSON(*outGolden, rep); err != nil {
			return err
		}
	}

	if *expectedPath != "" {
		b, err := os.ReadFile(*expectedPath)
		if err != nil {
			return err
		}
		var exp goldenReport
		if err := json.Unmarshal(b, &exp); err != nil {
			return err
		}
		if rep.LineCount != exp.LineCount ||
			rep.TierStandard != exp.TierStandard ||
			rep.TierGold != exp.TierGold ||
			rep.TierPlatinum != exp.TierPlatinum ||
			rep.TotalAmountCents != exp.TotalAmountCents ||
			rep.CanonicalSortedSHA256 != exp.CanonicalSortedSHA256 {
			return fmt.Errorf("MISMATCH vs %s:\n  got:  lines=%d std=%d gold=%d plat=%d amt=%d sha=%s\n  want: lines=%d std=%d gold=%d plat=%d amt=%d sha=%s",
				*expectedPath,
				rep.LineCount, rep.TierStandard, rep.TierGold, rep.TierPlatinum, rep.TotalAmountCents, rep.CanonicalSortedSHA256,
				exp.LineCount, exp.TierStandard, exp.TierGold, exp.TierPlatinum, exp.TotalAmountCents, exp.CanonicalSortedSHA256)
		}
		if *strictOrder && rep.OrderedSHA256 != exp.OrderedSHA256 {
			return fmt.Errorf("ORDERED SHA-256 MISMATCH: got=%s want=%s", rep.OrderedSHA256, exp.OrderedSHA256)
		}
		fmt.Printf("PASS: %d records matched %s bit-for-bit (canonical_sorted_sha256=%s, ordered_match=%v)\n",
			rep.LineCount, *expectedPath, rep.CanonicalSortedSHA256, rep.OrderedSHA256 == exp.OrderedSHA256)
		return nil
	}

	return writeJSON("-", rep)
}

type rawCDC struct {
	Op     string `json:"op"`
	TsMs   int64  `json:"ts_ms"`
	Source struct {
		Table string `json:"table"`
		LSN   int64  `json:"lsn"`
	} `json:"source"`
	After *struct {
		ID          int64  `json:"id"`
		CustomerID  string `json:"customer_id"`
		Email       string `json:"email"`
		SSN         string `json:"ssn"`
		Currency    string `json:"currency"`
		AmountCents int64  `json:"amount_cents"`
		Region      string `json:"region"`
	} `json:"after"`
}

func cmdGolden(args []string) error {
	fs := flag.NewFlagSet("golden", flag.ExitOnError)
	inPath := fs.String("input", "", "input Debezium CDC NDJSON file")
	outGolden := fs.String("out-golden", "-", "output golden JSON summary")
	windowCap := fs.Int("window-cap", 65536, "sliding window dedup capacity")
	_ = fs.Parse(args)

	if *inPath == "" {
		return errors.New("missing -input")
	}
	f, err := os.Open(*inPath)
	if err != nil {
		return err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1024*1024), 16*1024*1024)

	seen := make(map[string]struct{}, *windowCap)
	ring := make([]string, 0, *windowCap)
	ringPos := 0

	var rep goldenReport
	rep.InputPath = *inPath
	ordHash := sha256.New()
	canonLines := make([]string, 0, 65536)

	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var ev rawCDC
		if err := json.Unmarshal(line, &ev); err != nil {
			return err
		}
		if ev.Op == "r" || ev.Op == "d" || ev.After == nil || ev.After.AmountCents < 1000 {
			continue
		}
		key := fmt.Sprintf("%s:%d", ev.Source.Table, ev.After.ID)
		if _, dup := seen[key]; dup {
			continue
		}
		if len(ring) < *windowCap {
			ring = append(ring, key)
		} else {
			delete(seen, ring[ringPos])
			ring[ringPos] = key
			ringPos = (ringPos + 1) % *windowCap
		}
		seen[key] = struct{}{}

		emailSum := sha256.Sum256([]byte(ev.After.Email))
		ssn := ev.After.SSN
		last4 := ssn
		if len(ssn) >= 4 {
			last4 = ssn[len(ssn)-4:]
		}
		tier := "standard"
		if ev.After.AmountCents >= 100000 {
			tier = "platinum"
			rep.TierPlatinum++
		} else if ev.After.AmountCents >= 25000 {
			tier = "gold"
			rep.TierGold++
		} else {
			rep.TierStandard++
		}
		rec := outRecord{
			AmountCents: ev.After.AmountCents,
			Currency:    ev.After.Currency,
			CustomerID:  ev.After.CustomerID,
			EmailSHA256: hex.EncodeToString(emailSum[:]),
			EventOp:     ev.Op,
			EventTsMs:   ev.TsMs,
			RecordID:    ev.After.ID,
			Region:      ev.After.Region,
			SrcLSN:      ev.Source.LSN,
			SrcTable:    ev.Source.Table,
			SSNRedacted: "***-**-" + last4,
			Tier:        tier,
		}
		rep.TotalAmountCents += rec.AmountCents
		canonBytes, err := json.Marshal(rec)
		if err != nil {
			return err
		}
		ordHash.Write(canonBytes)
		ordHash.Write([]byte{'\n'})
		canonLines = append(canonLines, string(canonBytes))
	}
	if err := sc.Err(); err != nil {
		return err
	}

	rep.LineCount = len(canonLines)
	rep.OrderedSHA256 = hex.EncodeToString(ordHash.Sum(nil))
	sort.Strings(canonLines)
	sortedHash := sha256.New()
	for _, cl := range canonLines {
		sortedHash.Write([]byte(cl))
		sortedHash.Write([]byte{'\n'})
	}
	rep.CanonicalSortedSHA256 = hex.EncodeToString(sortedHash.Sum(nil))
	return writeJSON(*outGolden, rep)
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "usage: %s <generate|verify|golden> [flags]\n", os.Args[0])
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "generate":
		err = cmdGenerate(os.Args[2:])
	case "verify":
		err = cmdVerify(os.Args[2:])
	case "golden":
		err = cmdGolden(os.Args[2:])
	default:
		err = fmt.Errorf("unknown subcommand %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}
