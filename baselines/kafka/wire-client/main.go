package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

// --- Kafka binary encoding helpers (non-flexible protocol versions supported by Kafka 4.4.0) ---

type encBuf struct {
	b []byte
}

func (e *encBuf) reset() { e.b = e.b[:0] }
func (e *encBuf) putI8(v int8) { e.b = append(e.b, byte(v)) }
func (e *encBuf) putI16(v int16) { e.b = binary.BigEndian.AppendUint16(e.b, uint16(v)) }
func (e *encBuf) putI32(v int32) { e.b = binary.BigEndian.AppendUint32(e.b, uint32(v)) }
func (e *encBuf) putU32(v uint32) { e.b = binary.BigEndian.AppendUint32(e.b, v) }
func (e *encBuf) putI64(v int64) { e.b = binary.BigEndian.AppendUint64(e.b, uint64(v)) }
func (e *encBuf) putStr(s string) {
	e.putI16(int16(len(s)))
	e.b = append(e.b, s...)
}
func (e *encBuf) putNullStr() { e.putI16(-1) }
func (e *encBuf) putBytes(p []byte) {
	if p == nil {
		e.putI32(-1)
		return
	}
	e.putI32(int32(len(p)))
	e.b = append(e.b, p...)
}
func (e *encBuf) putVarint(v int64) {
	// Kafka signed zigzag varint
	uv := uint64((v << 1) ^ (v >> 63))
	for uv >= 0x80 {
		e.b = append(e.b, byte(uv)|0x80)
		uv >>= 7
	}
	e.b = append(e.b, byte(uv))
}

type decBuf struct {
	b   []byte
	pos int
}

func (d *decBuf) rem() int { return len(d.b) - d.pos }
func (d *decBuf) i8() (int8, error) {
	if d.rem() < 1 {
		return 0, io.ErrUnexpectedEOF
	}
	v := int8(d.b[d.pos])
	d.pos++
	return v, nil
}
func (d *decBuf) i16() (int16, error) {
	if d.rem() < 2 {
		return 0, io.ErrUnexpectedEOF
	}
	v := int16(binary.BigEndian.Uint16(d.b[d.pos : d.pos+2]))
	d.pos += 2
	return v, nil
}
func (d *decBuf) i32() (int32, error) {
	if d.rem() < 4 {
		return 0, io.ErrUnexpectedEOF
	}
	v := int32(binary.BigEndian.Uint32(d.b[d.pos : d.pos+4]))
	d.pos += 4
	return v, nil
}
func (d *decBuf) u32() (uint32, error) {
	v, err := d.i32()
	return uint32(v), err
}
func (d *decBuf) i64() (int64, error) {
	if d.rem() < 8 {
		return 0, io.ErrUnexpectedEOF
	}
	v := int64(binary.BigEndian.Uint64(d.b[d.pos : d.pos+8]))
	d.pos += 8
	return v, nil
}
func (d *decBuf) str() (string, error) {
	n, err := d.i16()
	if err != nil {
		return "", err
	}
	if n < 0 {
		return "", nil
	}
	if d.rem() < int(n) {
		return "", io.ErrUnexpectedEOF
	}
	s := string(d.b[d.pos : d.pos+int(n)])
	d.pos += int(n)
	return s, nil
}
func (d *decBuf) bytes() ([]byte, error) {
	n, err := d.i32()
	if err != nil {
		return nil, err
	}
	if n < 0 {
		return nil, nil
	}
	if d.rem() < int(n) {
		return nil, io.ErrUnexpectedEOF
	}
	out := d.b[d.pos : d.pos+int(n)]
	d.pos += int(n)
	return out, nil
}
func (d *decBuf) varint() (int64, error) {
	var uv uint64
	var shift uint
	for {
		if d.pos >= len(d.b) {
			return 0, io.ErrUnexpectedEOF
		}
		b := d.b[d.pos]
		d.pos++
		uv |= uint64(b&0x7f) << shift
		if b&0x80 == 0 {
			break
		}
		shift += 7
		if shift > 63 {
			return 0, errors.New("varint overflow")
		}
	}
	return int64((uv >> 1) ^ -(uv & 1)), nil
}

// --- Kafka v2 RecordBatch codec ---

type recordKV struct {
	Offset int64
	Ts     int64
	Key    []byte
	Val    []byte
}

func buildRecordBatchV2(baseTs int64, recs []recordKV, out *encBuf) []byte {
	out.reset()
	// Reserve 61-byte header
	out.putI64(0)                 // [0..8]   baseOffset
	out.putI32(0)                 // [8..12]  batchLength (patched)
	out.putI32(-1)                // [12..16] partitionLeaderEpoch
	out.putI8(2)                  // [16]     magic = 2
	out.putU32(0)                 // [17..21] crc32c (patched)
	out.putI16(0)                 // [21..23] attributes (uncompressed, CreateTime)
	out.putI32(int32(len(recs) - 1)) // [23..27] lastOffsetDelta
	out.putI64(baseTs)            // [27..35] baseTimestamp
	out.putI64(baseTs)            // [35..43] maxTimestamp
	out.putI64(-1)                // [43..51] producerId
	out.putI16(-1)                // [51..53] producerEpoch
	out.putI32(-1)                // [53..57] baseSequence
	out.putI32(int32(len(recs)))  // [57..61] recordsCount

	var rbuf encBuf
	for i, r := range recs {
		rbuf.reset()
		rbuf.putI8(0) // attributes
		tsDelta := int64(0)
		if r.Ts > 0 {
			tsDelta = r.Ts - baseTs
		}
		rbuf.putVarint(tsDelta)
		rbuf.putVarint(int64(i))
		if r.Key == nil {
			rbuf.putVarint(-1)
		} else {
			rbuf.putVarint(int64(len(r.Key)))
			rbuf.b = append(rbuf.b, r.Key...)
		}
		if r.Val == nil {
			rbuf.putVarint(-1)
		} else {
			rbuf.putVarint(int64(len(r.Val)))
			rbuf.b = append(rbuf.b, r.Val...)
		}
		rbuf.putVarint(0) // headersCount = 0

		out.putVarint(int64(len(rbuf.b)))
		out.b = append(out.b, rbuf.b...)
	}

	batchLen := int32(len(out.b) - 12)
	binary.BigEndian.PutUint32(out.b[8:12], uint32(batchLen))
	crc := crc32.Checksum(out.b[21:], crc32cTable)
	binary.BigEndian.PutUint32(out.b[17:21], crc)
	return out.b
}

func decodeRecordBatchesV2(raw []byte) ([]recordKV, error) {
	d := decBuf{b: raw}
	var recs []recordKV
	for d.rem() >= 12 {
		start := d.pos
		baseOff, err := d.i64()
		if err != nil {
			return nil, err
		}
		batchLen, err := d.i32()
		if err != nil {
			return nil, err
		}
		if batchLen < 49 || d.rem() < int(batchLen) {
			// Truncated trailing batch in Fetch max_bytes slice is normal in Kafka Fetch!
			break
		}
		batchEnd := start + 12 + int(batchLen)
		_, _ = d.i32() // leader epoch
		magic, _ := d.i8()
		if magic != 2 {
			return nil, fmt.Errorf("unexpected record batch magic=%d", magic)
		}
		gotCRC, _ := d.u32()
		calcCRC := crc32.Checksum(d.b[start+21:batchEnd], crc32cTable)
		if gotCRC != calcCRC {
			return nil, fmt.Errorf("record batch crc mismatch at baseOffset=%d: got=%#x calc=%#x", baseOff, gotCRC, calcCRC)
		}
		attrs, _ := d.i16()
		if attrs&0x7 != 0 {
			return nil, fmt.Errorf("compressed batch attrs=%d not supported in raw wire decoder", attrs)
		}
		_, _ = d.i32() // lastOffsetDelta
		baseTs, _ := d.i64()
		_, _ = d.i64() // maxTimestamp
		_, _ = d.i64() // producerId
		_, _ = d.i16() // producerEpoch
		_, _ = d.i32() // baseSequence
		recCount, _ := d.i32()

		for i := int32(0); i < recCount; i++ {
			recLen, err := d.varint()
			if err != nil {
				return nil, err
			}
			recEnd := d.pos + int(recLen)
			_, err = d.i8() // attrs
			if err != nil {
				return nil, err
			}
			tsDelta, err := d.varint()
			if err != nil {
				return nil, err
			}
			offDelta, err := d.varint()
			if err != nil {
				return nil, err
			}
			kLen, err := d.varint()
			if err != nil {
				return nil, err
			}
			var key []byte
			if kLen >= 0 {
				key = append([]byte(nil), d.b[d.pos:d.pos+int(kLen)]...)
				d.pos += int(kLen)
			}
			vLen, err := d.varint()
			if err != nil {
				return nil, err
			}
			var val []byte
			if vLen >= 0 {
				val = append([]byte(nil), d.b[d.pos:d.pos+int(vLen)]...)
				d.pos += int(vLen)
			}
			// Skip headers if any
			d.pos = recEnd
			recs = append(recs, recordKV{
				Offset: baseOff + offDelta,
				Ts:     baseTs + tsDelta,
				Key:    key,
				Val:    val,
			})
		}
		d.pos = batchEnd
	}
	return recs, nil
}

// --- Kafka TCP Client ---

type kafkaConn struct {
	c       net.Conn
	r       *bufio.Reader
	w       *bufio.Writer
	corrID  int32
	reqBuf  encBuf
	respBuf []byte
}

func dialKafka(addr string, timeout time.Duration) (*kafkaConn, error) {
	c, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, err
	}
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	return &kafkaConn{
		c: c,
		r: bufio.NewReaderSize(c, 256*1024),
		w: bufio.NewWriterSize(c, 256*1024),
	}, nil
}

func (k *kafkaConn) Close() error { return k.c.Close() }

func (k *kafkaConn) roundTrip(apiKey, apiVer int16, body []byte, expectResp bool) ([]byte, error) {
	k.corrID++
	corr := k.corrID
	k.reqBuf.reset()
	k.reqBuf.putI32(0) // frame length placeholder
	k.reqBuf.putI16(apiKey)
	k.reqBuf.putI16(apiVer)
	k.reqBuf.putI32(corr)
	k.reqBuf.putStr("blood-wire-bench")
	k.reqBuf.b = append(k.reqBuf.b, body...)
	binary.BigEndian.PutUint32(k.reqBuf.b[0:4], uint32(len(k.reqBuf.b)-4))

	if _, err := k.w.Write(k.reqBuf.b); err != nil {
		return nil, err
	}
	if err := k.w.Flush(); err != nil {
		return nil, err
	}
	if !expectResp {
		return nil, nil
	}

	var lenBuf [4]byte
	if _, err := io.ReadFull(k.r, lenBuf[:]); err != nil {
		return nil, err
	}
	frameLen := int(binary.BigEndian.Uint32(lenBuf[:]))
	if frameLen < 4 || frameLen > 128*1024*1024 {
		return nil, fmt.Errorf("invalid response frame len=%d", frameLen)
	}
	if cap(k.respBuf) < frameLen {
		k.respBuf = make([]byte, frameLen)
	}
	resp := k.respBuf[:frameLen]
	if _, err := io.ReadFull(k.r, resp); err != nil {
		return nil, err
	}
	gotCorr := int32(binary.BigEndian.Uint32(resp[0:4]))
	if gotCorr != corr {
		return nil, fmt.Errorf("correlation mismatch: got %d want %d", gotCorr, corr)
	}
	return resp[4:], nil
}

func (k *kafkaConn) apiVersionsV0() (int, error) {
	resp, err := k.roundTrip(18, 0, nil, true)
	if err != nil {
		return 0, err
	}
	d := decBuf{b: resp}
	errCode, err := d.i16()
	if err != nil {
		return 0, err
	}
	if errCode != 0 {
		return 0, fmt.Errorf("ApiVersions error_code=%d", errCode)
	}
	n, err := d.i32()
	return int(n), err
}

func (k *kafkaConn) metadataV4(topic string, autoCreate bool) (int, error) {
	var body encBuf
	if topic == "" {
		body.putI32(-1)
	} else {
		body.putI32(1)
		body.putStr(topic)
	}
	if autoCreate {
		body.putI8(1)
	} else {
		body.putI8(0)
	}
	resp, err := k.roundTrip(3, 4, body.b, true)
	if err != nil {
		return 0, err
	}
	d := decBuf{b: resp}
	_, err = d.i32() // throttle_time_ms
	if err != nil {
		return 0, err
	}
	brokersN, err := d.i32()
	if err != nil {
		return 0, err
	}
	for i := int32(0); i < brokersN; i++ {
		_, _ = d.i32() // node_id
		_, _ = d.str() // host
		_, _ = d.i32() // port
		_, _ = d.str() // rack
	}
	_, _ = d.str() // cluster_id
	_, _ = d.i32() // controller_id
	topicsN, err := d.i32()
	if err != nil {
		return 0, err
	}
	partCount := 0
	for i := int32(0); i < topicsN; i++ {
		ec, _ := d.i16()
		tname, _ := d.str()
		_, _ = d.i8() // is_internal
		pn, _ := d.i32()
		for p := int32(0); p < pn; p++ {
			_, _ = d.i16() // err
			_, _ = d.i32() // partition_index
			_, _ = d.i32() // leader_id
			rn, _ := d.i32()
			for j := int32(0); j < rn; j++ {
				_, _ = d.i32()
			}
			in, _ := d.i32()
			for j := int32(0); j < in; j++ {
				_, _ = d.i32()
			}
		}
		if tname == topic && ec == 0 {
			partCount = int(pn)
		}
	}
	return partCount, nil
}

func (k *kafkaConn) createTopicV2(topic string, partitions int32) error {
	var body encBuf
	body.putI32(1) // 1 topic
	body.putStr(topic)
	body.putI32(partitions)
	body.putI16(1) // rf = 1
	body.putI32(0) // replica_assignments
	body.putI32(0) // configs
	body.putI32(10000)
	body.putI8(0) // validate_only = false

	resp, err := k.roundTrip(19, 2, body.b, true)
	if err != nil {
		return err
	}
	d := decBuf{b: resp}
	_, _ = d.i32() // throttle_time_ms
	n, err := d.i32()
	if err != nil || n < 1 {
		return fmt.Errorf("CreateTopics decode error: n=%d err=%v", n, err)
	}
	_, _ = d.str()
	ec, _ := d.i16()
	msg, _ := d.str()
	if ec != 0 && ec != 36 { // 36 = TOPIC_ALREADY_EXISTS
		return fmt.Errorf("CreateTopics failed: code=%d msg=%s", ec, msg)
	}
	return nil
}

func (k *kafkaConn) produceV3(topic string, partition int32, acks int16, batchBytes []byte, bodyBuf *encBuf) (int64, error) {
	bodyBuf.reset()
	bodyBuf.putNullStr() // transactional_id
	bodyBuf.putI16(acks)
	bodyBuf.putI32(10000) // timeout_ms
	bodyBuf.putI32(1)     // 1 topic
	bodyBuf.putStr(topic)
	bodyBuf.putI32(1) // 1 partition
	bodyBuf.putI32(partition)
	bodyBuf.putBytes(batchBytes)

	resp, err := k.roundTrip(0, 3, bodyBuf.b, acks != 0)
	if err != nil {
		return -1, err
	}
	if acks == 0 {
		return 0, nil
	}
	d := decBuf{b: resp}
	tn, err := d.i32()
	if err != nil || tn < 1 {
		return -1, fmt.Errorf("Produce resp topics=%d err=%v", tn, err)
	}
	_, _ = d.str()
	pn, err := d.i32()
	if err != nil || pn < 1 {
		return -1, fmt.Errorf("Produce resp parts=%d err=%v", pn, err)
	}
	_, _ = d.i32() // index
	ec, _ := d.i16()
	baseOff, _ := d.i64()
	_, _ = d.i64() // log_append_time_ms
	if ec != 0 {
		return -1, fmt.Errorf("Produce error_code=%d", ec)
	}
	return baseOff, nil
}

func (k *kafkaConn) listOffsetsV1(topic string, partition int32, ts int64) (int64, error) {
	var body encBuf
	body.putI32(-1) // replica_id
	body.putI32(1)  // 1 topic
	body.putStr(topic)
	body.putI32(1) // 1 partition
	body.putI32(partition)
	body.putI64(ts) // -2 earliest, -1 latest

	resp, err := k.roundTrip(2, 1, body.b, true)
	if err != nil {
		return -1, err
	}
	d := decBuf{b: resp}
	_, err = d.i32() // topics len
	if err != nil {
		return -1, err
	}
	_, _ = d.str()
	_, _ = d.i32() // parts len
	_, _ = d.i32() // part index
	ec, _ := d.i16()
	_, _ = d.i64() // timestamp
	off, err := d.i64()
	if ec != 0 {
		return -1, fmt.Errorf("ListOffsets error_code=%d", ec)
	}
	return off, err
}

func (k *kafkaConn) fetchV4(topic string, partition int32, fetchOffset int64, maxBytes int32, bodyBuf *encBuf) (int64, []byte, error) {
	bodyBuf.reset()
	bodyBuf.putI32(-1)       // replica_id
	bodyBuf.putI32(100)      // max_wait_ms
	bodyBuf.putI32(1)        // min_bytes
	bodyBuf.putI32(maxBytes) // max_bytes
	bodyBuf.putI8(0)         // isolation_level = READ_UNCOMMITTED
	bodyBuf.putI32(1)        // 1 topic
	bodyBuf.putStr(topic)
	bodyBuf.putI32(1) // 1 partition
	bodyBuf.putI32(partition)
	bodyBuf.putI64(fetchOffset)
	bodyBuf.putI32(maxBytes)

	resp, err := k.roundTrip(1, 4, bodyBuf.b, true)
	if err != nil {
		return 0, nil, err
	}
	d := decBuf{b: resp}
	_, _ = d.i32() // throttle_time_ms
	tn, err := d.i32()
	if err != nil || tn < 1 {
		return 0, nil, fmt.Errorf("Fetch resp topics=%d err=%v", tn, err)
	}
	_, _ = d.str()
	pn, err := d.i32()
	if err != nil || pn < 1 {
		return 0, nil, fmt.Errorf("Fetch resp parts=%d err=%v", pn, err)
	}
	_, _ = d.i32() // partition_index
	ec, _ := d.i16()
	hwm, _ := d.i64()
	_, _ = d.i64() // last_stable_offset
	abN, _ := d.i32()
	for i := int32(0); i < abN; i++ {
		_, _ = d.i64()
		_, _ = d.i64()
	}
	recBytes, err := d.bytes()
	if ec != 0 {
		return 0, nil, fmt.Errorf("Fetch error_code=%d", ec)
	}
	return hwm, recBytes, err
}

// --- Metrics & Proc helpers ---

func readPidMem(pid int) (rssKiB, hwmKiB uint64) {
	if pid <= 0 {
		return 0, 0
	}
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0, 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fs := strings.Fields(line)
			if len(fs) >= 2 {
				rssKiB, _ = strconv.ParseUint(fs[1], 10, 64)
			}
		} else if strings.HasPrefix(line, "VmHWM:") {
			fs := strings.Fields(line)
			if len(fs) >= 2 {
				hwmKiB, _ = strconv.ParseUint(fs[1], 10, 64)
			}
		}
	}
	return rssKiB, hwmKiB
}

func percentile(sorted []float64, p float64) float64 {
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

// --- Subcommands ---

func cmdProbe(args []string) error {
	fs := flag.NewFlagSet("probe", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:9092", "broker host:port")
	_ = fs.Parse(args)

	c, err := dialKafka(*addr, 2*time.Second)
	if err != nil {
		return err
	}
	defer c.Close()
	nApis, err := c.apiVersionsV0()
	if err != nil {
		return err
	}
	if _, err := c.metadataV4("", false); err != nil {
		return err
	}
	fmt.Printf("OK addr=%s api_versions=%d\n", *addr, nApis)
	return nil
}

func cmdVerify(args []string) error {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:9092", "broker host:port")
	topic := fs.String("topic", "verify-oracle", "topic name")
	count := fs.Int("records", 500, "number of records to produce and verify")
	batchSize := fs.Int("batch", 25, "records per batch")
	_ = fs.Parse(args)

	c, err := dialKafka(*addr, 5*time.Second)
	if err != nil {
		return err
	}
	defer c.Close()

	if err := c.createTopicV2(*topic, 1); err != nil {
		return err
	}
	// Wait briefly for metadata leader readiness
	for i := 0; i < 30; i++ {
		if p, err := c.metadataV4(*topic, false); err == nil && p >= 1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	expectedHash := sha256.New()
	var batchBuf, bodyBuf encBuf
	baseTs := time.Now().UnixMilli()
	var expectedStartOff int64 = -1

	for sent := 0; sent < *count; {
		n := *batchSize
		if sent+n > *count {
			n = *count - sent
		}
		recs := make([]recordKV, n)
		for i := 0; i < n; i++ {
			idx := sent + i
			key := []byte(fmt.Sprintf("key-%08d", idx))
			val := []byte(fmt.Sprintf("val-%08d-payload-deterministic-check", idx))
			recs[i] = recordKV{Ts: baseTs + int64(idx), Key: key, Val: val}
		}
		raw := buildRecordBatchV2(baseTs+int64(sent), recs, &batchBuf)
		baseOff, err := c.produceV3(*topic, 0, 1, raw, &bodyBuf)
		if err != nil {
			return fmt.Errorf("produce at sent=%d: %w", sent, err)
		}
		if expectedStartOff < 0 {
			expectedStartOff = baseOff
		}
		for i, r := range recs {
			var ob [8]byte
			binary.BigEndian.PutUint64(ob[:], uint64(baseOff+int64(i)))
			expectedHash.Write(ob[:])
			expectedHash.Write(r.Key)
			expectedHash.Write(r.Val)
		}
		sent += n
	}

	latestOff, err := c.listOffsetsV1(*topic, 0, -1)
	if err != nil {
		return err
	}
	if latestOff < expectedStartOff+int64(*count) {
		return fmt.Errorf("ListOffsets LEO=%d < expected %d", latestOff, expectedStartOff+int64(*count))
	}

	// Fetch back all records and compare SHA-256
	gotHash := sha256.New()
	fetched := 0
	nextOff := expectedStartOff
	for fetched < *count {
		_, recBytes, err := c.fetchV4(*topic, 0, nextOff, 1024*1024, &bodyBuf)
		if err != nil {
			return err
		}
		if len(recBytes) == 0 {
			return fmt.Errorf("empty fetch at offset=%d after %d/%d records", nextOff, fetched, *count)
		}
		recs, err := decodeRecordBatchesV2(recBytes)
		if err != nil {
			return err
		}
		for _, r := range recs {
			if r.Offset < nextOff {
				continue
			}
			if r.Offset != nextOff {
				return fmt.Errorf("offset gap: got %d expected %d", r.Offset, nextOff)
			}
			var ob [8]byte
			binary.BigEndian.PutUint64(ob[:], uint64(r.Offset))
			gotHash.Write(ob[:])
			gotHash.Write(r.Key)
			gotHash.Write(r.Val)
			nextOff++
			fetched++
			if fetched == *count {
				break
			}
		}
	}

	expHex := hex.EncodeToString(expectedHash.Sum(nil))
	gotHex := hex.EncodeToString(gotHash.Sum(nil))
	if expHex != gotHex {
		return fmt.Errorf("SHA-256 mismatch: got=%s want=%s", gotHex, expHex)
	}
	fmt.Printf("PASS: verified %d records on %s topic=%s offsets=[%d..%d] sha256=%s\n",
		*count, *addr, *topic, expectedStartOff, expectedStartOff+int64(*count)-1, gotHex)
	return nil
}

type produceBenchReport struct {
	Addr             string  `json:"addr"`
	Topic            string  `json:"topic"`
	Partitions       int     `json:"partitions"`
	Conns            int     `json:"conns"`
	Acks             int     `json:"acks"`
	BatchRecords     int     `json:"batch_records"`
	RecordBytes      int     `json:"record_bytes"`
	TargetRateMsgSec int     `json:"target_rate_msg_s"`
	OpenLoop         bool    `json:"open_loop"`
	WarmupSec        float64 `json:"warmup_sec"`
	DurationSec      float64 `json:"duration_sec"`
	TotalBatches     int64   `json:"total_batches"`
	TotalRecords     int64   `json:"total_records"`
	TotalPayloadMB   float64 `json:"total_payload_mb"`
	ThroughputMsgSec float64 `json:"throughput_msg_s"`
	ThroughputMBSec  float64 `json:"throughput_mb_s"`
	P50Us            float64 `json:"p50_us"`
	P95Us            float64 `json:"p95_us"`
	P99Us            float64 `json:"p99_us"`
	P999Us           float64 `json:"p999_us"`
	MaxUs            float64 `json:"max_us"`
	BrokerSteadyRSSMiB float64 `json:"broker_steady_rss_mib"`
	BrokerPeakHWMMiB float64 `json:"broker_peak_hwm_mib"`
}

func cmdBenchProduce(args []string) error {
	fs := flag.NewFlagSet("bench-produce", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:9092", "broker host:port")
	topic := fs.String("topic", "bench-wire", "topic name")
	partitions := fs.Int("partitions", 1, "number of partitions")
	conns := fs.Int("conns", 1, "concurrent producer connections")
	batchRecs := fs.Int("batch-records", 1, "records per Produce batch (1 = ultra-low-latency linger=0)")
	recordBytes := fs.Int("record-bytes", 512, "value size per record in bytes")
	acks := fs.Int("acks", 1, "Kafka Produce acks (0 or 1)")
	rateMsgSec := fs.Int("rate", 0, "target msg/s across all conns (0 = saturated closed-loop, >0 = open-loop coordinated-omission-free)")
	warmupSec := fs.Float64("warmup-sec", 2.0, "warmup duration in seconds")
	durationSec := fs.Float64("duration-sec", 5.0, "measurement duration in seconds")
	brokerPID := fs.Int("broker-pid", 0, "optional broker PID for /proc/<pid>/status RSS/VmHWM sampling")
	outJSON := fs.String("out-json", "-", "output JSON report path")
	_ = fs.Parse(args)

	admin, err := dialKafka(*addr, 5*time.Second)
	if err != nil {
		return err
	}
	if err := admin.createTopicV2(*topic, int32(*partitions)); err != nil {
		admin.Close()
		return err
	}
	for i := 0; i < 40; i++ {
		if p, err := admin.metadataV4(*topic, false); err == nil && p >= *partitions {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	admin.Close()

	// Pre-build a realistic v2 RecordBatch template per worker
	valTemplate := make([]byte, *recordBytes)
	for i := range valTemplate {
		valTemplate[i] = byte('a' + (i % 26))
	}
	recsTemplate := make([]recordKV, *batchRecs)
	for i := 0; i < *batchRecs; i++ {
		recsTemplate[i] = recordKV{
			Key: []byte(fmt.Sprintf("k-%06d", i)),
			Val: valTemplate,
		}
	}

	var totalBatches atomic.Int64
	var firstErr error
	var errOnce sync.Once
	var mu sync.Mutex
	var allLatUs []float64

	warmupDur := time.Duration(*warmupSec * float64(time.Second))
	measDur := time.Duration(*durationSec * float64(time.Second))
	openLoop := *rateMsgSec > 0

	var batchInterval time.Duration
	if openLoop {
		batchesPerSecPerConn := float64(*rateMsgSec) / (float64(*batchRecs) * float64(*conns))
		if batchesPerSecPerConn < 1.0 {
			batchesPerSecPerConn = 1.0
		}
		batchInterval = time.Duration(float64(time.Second) / batchesPerSecPerConn)
	}

	var wg sync.WaitGroup
	benchStart := time.Now().Add(warmupDur)
	benchEnd := benchStart.Add(measDur)

	for cid := 0; cid < *conns; cid++ {
		wg.Add(1)
		go func(connID int) {
			defer wg.Done()
			c, err := dialKafka(*addr, 5*time.Second)
			if err != nil {
				errOnce.Do(func() { firstErr = err })
				return
			}
			defer c.Close()

			var batchBuf, bodyBuf encBuf
			raw := buildRecordBatchV2(time.Now().UnixMilli(), recsTemplate, &batchBuf)
			part := int32(connID % *partitions)
			lat := make([]float64, 0, 16384)

			// Warmup phase
			for time.Now().Before(benchStart) {
				if _, err := c.produceV3(*topic, part, int16(*acks), raw, &bodyBuf); err != nil {
					errOnce.Do(func() { firstErr = err })
					return
				}
			}

			// Measurement phase
			nextScheduled := time.Now()
			for {
				now := time.Now()
				if !now.Before(benchEnd) {
					break
				}
				var sendRef time.Time
				if openLoop {
					if now.Before(nextScheduled) {
						time.Sleep(time.Until(nextScheduled))
					}
					// Coordinated-omission-free: measure from intended schedule timestamp!
					sendRef = nextScheduled
					nextScheduled = nextScheduled.Add(batchInterval)
				} else {
					sendRef = time.Now()
				}

				if _, err := c.produceV3(*topic, part, int16(*acks), raw, &bodyBuf); err != nil {
					errOnce.Do(func() { firstErr = err })
					return
				}
				lat = append(lat, float64(time.Since(sendRef).Nanoseconds())/1000.0)
				totalBatches.Add(1)
			}

			mu.Lock()
			allLatUs = append(allLatUs, lat...)
			mu.Unlock()
		}(cid)
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}

	sort.Float64s(allLatUs)
	batches := totalBatches.Load()
	records := batches * int64(*batchRecs)
	payloadBytes := float64(records) * float64(*recordBytes+8)
	rssKiB, hwmKiB := readPidMem(*brokerPID)

	rep := produceBenchReport{
		Addr:               *addr,
		Topic:              *topic,
		Partitions:         *partitions,
		Conns:              *conns,
		Acks:               *acks,
		BatchRecords:       *batchRecs,
		RecordBytes:        *recordBytes,
		TargetRateMsgSec:   *rateMsgSec,
		OpenLoop:           openLoop,
		WarmupSec:          *warmupSec,
		DurationSec:        *durationSec,
		TotalBatches:       batches,
		TotalRecords:       records,
		TotalPayloadMB:     payloadBytes / (1024 * 1024),
		ThroughputMsgSec:   float64(records) / *durationSec,
		ThroughputMBSec:    (payloadBytes / (1024 * 1024)) / *durationSec,
		P50Us:              percentile(allLatUs, 0.50),
		P95Us:              percentile(allLatUs, 0.95),
		P99Us:              percentile(allLatUs, 0.99),
		P999Us:             percentile(allLatUs, 0.999),
		MaxUs:              percentile(allLatUs, 1.0),
		BrokerSteadyRSSMiB: float64(rssKiB) / 1024.0,
		BrokerPeakHWMMiB:   float64(hwmKiB) / 1024.0,
	}
	return writeJSON(*outJSON, rep)
}

type fetchBenchReport struct {
	Addr             string  `json:"addr"`
	Topic            string  `json:"topic"`
	TotalRecords     int64   `json:"total_records"`
	TotalWireMB      float64 `json:"total_wire_mb"`
	ElapsedMs        float64 `json:"elapsed_ms"`
	ThroughputMsgSec float64 `json:"throughput_msg_s"`
	ThroughputMBSec  float64 `json:"throughput_mb_s"`
	FetchCalls       int     `json:"fetch_calls"`
	P50Us            float64 `json:"p50_us"`
	P99Us            float64 `json:"p99_us"`
	P999Us           float64 `json:"p999_us"`
}

func cmdBenchFetch(args []string) error {
	fs := flag.NewFlagSet("bench-fetch", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:9092", "broker host:port")
	topic := fs.String("topic", "bench-wire", "topic name")
	maxRecords := fs.Int64("max-records", 0, "max records to read (0 = read until LEO)")
	maxBytes := fs.Int("max-bytes", 1048576, "Fetch max_bytes per RPC")
	outJSON := fs.String("out-json", "-", "output JSON report path")
	_ = fs.Parse(args)

	c, err := dialKafka(*addr, 5*time.Second)
	if err != nil {
		return err
	}
	defer c.Close()

	earliest, err := c.listOffsetsV1(*topic, 0, -2)
	if err != nil {
		return err
	}
	latest, err := c.listOffsetsV1(*topic, 0, -1)
	if err != nil {
		return err
	}
	targetEnd := latest
	if *maxRecords > 0 && earliest+*maxRecords < targetEnd {
		targetEnd = earliest + *maxRecords
	}

	var bodyBuf encBuf
	var latUs []float64
	var totalWireBytes int64
	var totalRecs int64
	nextOff := earliest

	start := time.Now()
	for nextOff < targetEnd {
		t0 := time.Now()
		_, raw, err := c.fetchV4(*topic, 0, nextOff, int32(*maxBytes), &bodyBuf)
		if err != nil {
			return err
		}
		latUs = append(latUs, float64(time.Since(t0).Nanoseconds())/1000.0)
		if len(raw) == 0 {
			break
		}
		totalWireBytes += int64(len(raw))
		recs, err := decodeRecordBatchesV2(raw)
		if err != nil {
			return err
		}
		if len(recs) == 0 {
			break
		}
		for _, r := range recs {
			if r.Offset >= nextOff && r.Offset < targetEnd {
				totalRecs++
				nextOff = r.Offset + 1
			}
		}
	}
	elapsed := time.Since(start)
	sort.Float64s(latUs)
	mb := float64(totalWireBytes) / (1024 * 1024)

	rep := fetchBenchReport{
		Addr:             *addr,
		Topic:            *topic,
		TotalRecords:     totalRecs,
		TotalWireMB:      mb,
		ElapsedMs:        float64(elapsed.Microseconds()) / 1000.0,
		ThroughputMsgSec: float64(totalRecs) / elapsed.Seconds(),
		ThroughputMBSec:  mb / elapsed.Seconds(),
		FetchCalls:       len(latUs),
		P50Us:            percentile(latUs, 0.50),
		P99Us:            percentile(latUs, 0.99),
		P999Us:           percentile(latUs, 0.999),
	}
	return writeJSON(*outJSON, rep)
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "usage: %s <probe|verify|bench-produce|bench-fetch> [flags]\n", os.Args[0])
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "probe":
		err = cmdProbe(os.Args[2:])
	case "verify":
		err = cmdVerify(os.Args[2:])
	case "bench-produce":
		err = cmdBenchProduce(os.Args[2:])
	case "bench-fetch":
		err = cmdBenchFetch(os.Args[2:])
	default:
		err = fmt.Errorf("unknown subcommand %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}
