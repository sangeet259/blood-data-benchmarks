import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.record.internal.FileLogInputStream;
import org.apache.kafka.common.record.internal.FileRecords;
import org.apache.kafka.common.record.internal.MemoryRecords;
import org.apache.kafka.common.record.internal.Record;
import org.apache.kafka.common.record.internal.SimpleRecord;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.server.util.KafkaScheduler;
import org.apache.kafka.storage.internals.log.Cleaner;
import org.apache.kafka.storage.internals.log.CleanerStats;
import org.apache.kafka.storage.internals.log.LogConfig;
import org.apache.kafka.storage.internals.log.LogDirFailureChannel;
import org.apache.kafka.storage.internals.log.LogSegment;
import org.apache.kafka.storage.internals.log.LogToClean;
import org.apache.kafka.storage.internals.log.ProducerStateManagerConfig;
import org.apache.kafka.storage.internals.log.SkimpyOffsetMap;
import org.apache.kafka.storage.internals.log.UnifiedLog;
import org.apache.kafka.storage.internals.utils.Throttler;
import org.apache.kafka.storage.log.metrics.BrokerTopicStats;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Direct Apache Kafka 4.4.0 storage-engine baseline harness:
 *  - generate: creates deterministic real Kafka v2 .log/.index/.timeindex segments via UnifiedLog + MemoryRecords
 *  - scan: benchmarks real Kafka FileRecords deep CRC32C validation + zigzag varint record scan + prefix filter
 *  - compact: benchmarks real unmodified Kafka org.apache.kafka.storage.internals.log.Cleaner + SkimpyOffsetMap
 *  - verify-compacted: verifies any compacted .log file (from Kafka or Blood) against golden expected state
 */
public class KafkaLogBench {

    static final class SplitMix64 {
        long state;
        SplitMix64(long seed) { this.state = seed; }
        long next() {
            state += 0x9e3779b97f4a7c15L;
            long z = state;
            z = (z ^ (z >>> 30)) * 0xbf58476d1ce4e5b9L;
            z = (z ^ (z >>> 27)) * 0x94d049bb133111ebL;
            return z ^ (z >>> 31);
        }
    }

    static long[] readProcMemKiB() {
        long rss = 0, hwm = 0;
        try {
            for (String line : Files.readAllLines(Path.of("/proc/self/status"))) {
                if (line.startsWith("VmRSS:")) {
                    rss = Long.parseLong(line.trim().split("\\s+")[1]);
                } else if (line.startsWith("VmHWM:")) {
                    hwm = Long.parseLong(line.trim().split("\\s+")[1]);
                }
            }
        } catch (Exception ignored) {}
        return new long[]{rss, hwm};
    }

    static void deleteRec(Path p) throws IOException {
        if (!Files.exists(p)) return;
        try (Stream<Path> s = Files.walk(p)) {
            s.sorted(Comparator.reverseOrder()).forEach(f -> {
                try { Files.deleteIfExists(f); } catch (IOException ignored) {}
            });
        }
    }

    static void copyDir(Path src, Path dst) throws IOException {
        deleteRec(dst);
        Files.createDirectories(dst);
        try (Stream<Path> s = Files.walk(src)) {
            for (Path p : (Iterable<Path>) s::iterator) {
                Path rel = src.relativize(p);
                Path target = dst.resolve(rel);
                if (Files.isDirectory(p)) {
                    Files.createDirectories(target);
                } else {
                    Files.copy(p, target, StandardCopyOption.REPLACE_EXISTING);
                }
            }
        }
    }

    static UnifiedLog openUnifiedLog(File topicPartDir, KafkaScheduler scheduler, BrokerTopicStats stats) throws IOException {
        Map<String, Object> props = new HashMap<>();
        props.put(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT);
        props.put(TopicConfig.SEGMENT_BYTES_CONFIG, 1024 * 1024 * 1024); // 1 GiB single segment
        props.put(TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG, 0.01);
        props.put(TopicConfig.DELETE_RETENTION_MS_CONFIG, 86400000L);
        props.put(TopicConfig.MIN_COMPACTION_LAG_MS_CONFIG, 0L);
        LogConfig cfg = new LogConfig(props);
        return UnifiedLog.create(
            topicPartDir,
            cfg,
            0L,
            0L,
            scheduler,
            stats,
            Time.SYSTEM,
            60000,
            new ProducerStateManagerConfig(86400000, false),
            Integer.MAX_VALUE,
            new LogDirFailureChannel(10),
            false,
            Optional.empty()
        );
    }

    static byte[] bufToBytes(ByteBuffer bb) {
        if (bb == null) return null;
        ByteBuffer dup = bb.duplicate();
        byte[] out = new byte[dup.remaining()];
        dup.get(out);
        return out;
    }

    static String sha256Hex(MessageDigest md) {
        return HexFormat.of().formatHex(md.digest());
    }

    static void updateLongBE(MessageDigest md, long v) {
        byte[] b = new byte[8];
        for (int i = 7; i >= 0; i--) {
            b[i] = (byte) (v & 0xff);
            v >>>= 8;
        }
        md.update(b);
    }

    static void updateIntBE(MessageDigest md, int v) {
        byte[] b = new byte[4];
        b[0] = (byte) (v >>> 24);
        b[1] = (byte) (v >>> 16);
        b[2] = (byte) (v >>> 8);
        b[3] = (byte) v;
        md.update(b);
    }

    static final class LatestRec {
        long offset;
        byte[] value; // null if tombstone
        LatestRec(long offset, byte[] value) {
            this.offset = offset;
            this.value = value;
        }
    }

    static void cmdGenerate(String[] args) throws Exception {
        if (args.length < 7) {
            System.err.println("usage: generate <out_dir> <num_records> <num_keys> <value_bytes> <tombstone_pct> <records_per_batch> <seed>");
            System.exit(2);
        }
        Path outDir = Path.of(args[0]);
        int numRecords = Integer.parseInt(args[1]);
        int numKeys = Integer.parseInt(args[2]);
        int valueBytes = Integer.parseInt(args[3]);
        int tombstonePct = Integer.parseInt(args[4]);
        int batchSize = Integer.parseInt(args[5]);
        long seed = Long.parseLong(args[6]);

        Path partDir = outDir.resolve("bench-compact-0");
        deleteRec(outDir);
        Files.createDirectories(partDir);

        KafkaScheduler scheduler = new KafkaScheduler(1, true, "bench-sched-");
        scheduler.startup();
        BrokerTopicStats stats = new BrokerTopicStats();

        SplitMix64 rng = new SplitMix64(seed);
        long baseTs = 1700000000000L;
        MessageDigest allDigest = MessageDigest.getInstance("SHA-256");
        TreeMap<String, LatestRec> latestByKey = new TreeMap<>();
        long tombstones = 0;
        long totalBatches = 0;
        long offset = 0;

        byte[] alphabet = "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ-_".getBytes(StandardCharsets.US_ASCII);

        try (UnifiedLog log = openUnifiedLog(partDir.toFile(), scheduler, stats)) {
            int remaining = numRecords;
            while (remaining > 0) {
                int n = Math.min(batchSize, remaining);
                SimpleRecord[] recs = new SimpleRecord[n];
                for (int i = 0; i < n; i++) {
                    long r = rng.next();
                    long keyIdx = Long.remainderUnsigned(r, numKeys);
                    // Key prefix "acct-" for ~25% of keys, "ordr-" for ~25%, "evnt-" for ~50% (great for prefix filter!)
                    String prefix = (keyIdx % 4 == 0) ? "acct-" : ((keyIdx % 4 == 1) ? "ordr-" : "evnt-");
                    String keyStr = String.format(Locale.ROOT, "%s%011d", prefix, keyIdx);
                    byte[] keyBytes = keyStr.getBytes(StandardCharsets.UTF_8);

                    boolean isTombstone = (Long.remainderUnsigned(r >>> 16, 100) < tombstonePct);
                    byte[] valBytes = null;
                    if (!isTombstone) {
                        valBytes = new byte[valueBytes];
                        long vr = rng.next();
                        // Deterministic payload seeded per record
                        for (int j = 0; j < valueBytes; j++) {
                            valBytes[j] = alphabet[(int) ((vr + j * 31L) & 63L)];
                        }
                    } else {
                        tombstones++;
                    }
                    long ts = baseTs + offset * 2L;
                    recs[i] = new SimpleRecord(ts, keyBytes, valBytes);

                    updateLongBE(allDigest, offset);
                    updateIntBE(allDigest, keyBytes.length);
                    allDigest.update(keyBytes);
                    if (valBytes == null) {
                        updateIntBE(allDigest, -1);
                    } else {
                        updateIntBE(allDigest, valBytes.length);
                        allDigest.update(valBytes);
                    }
                    latestByKey.put(keyStr, new LatestRec(offset, valBytes));
                    offset++;
                }
                MemoryRecords mr = MemoryRecords.withRecords(Compression.NONE, recs);
                log.appendAsLeader(mr, 0);
                totalBatches++;
                remaining -= n;
            }
            // Roll an empty active segment so segment 00000000000000000000.log is inactive & cleanable by Kafka Cleaner!
            log.flush(false);
            log.roll();
            log.flush(false);
        } finally {
            stats.close();
            scheduler.shutdown();
        }

        // Compute golden compacted oracle (keep latest offset per key; note Kafka retains tombstones inside delete.retention.ms,
        // so compute BOTH surviving_with_tombstones AND live_non_tombstone hashes!)
        MessageDigest compactWithTombDigest = MessageDigest.getInstance("SHA-256");
        MessageDigest compactLiveOnlyDigest = MessageDigest.getInstance("SHA-256");
        long latestLiveCount = 0;
        long latestTombCount = 0;
        for (Map.Entry<String, LatestRec> e : latestByKey.entrySet()) {
            byte[] kb = e.getKey().getBytes(StandardCharsets.UTF_8);
            LatestRec lr = e.getValue();
            updateLongBE(compactWithTombDigest, lr.offset);
            updateIntBE(compactWithTombDigest, kb.length);
            compactWithTombDigest.update(kb);
            if (lr.value == null) {
                updateIntBE(compactWithTombDigest, -1);
                latestTombCount++;
            } else {
                updateIntBE(compactWithTombDigest, lr.value.length);
                compactWithTombDigest.update(lr.value);
                latestLiveCount++;

                updateLongBE(compactLiveOnlyDigest, lr.offset);
                updateIntBE(compactLiveOnlyDigest, kb.length);
                compactLiveOnlyDigest.update(kb);
                updateIntBE(compactLiveOnlyDigest, lr.value.length);
                compactLiveOnlyDigest.update(lr.value);
            }
        }

        Path seg0 = partDir.resolve("00000000000000000000.log");
        long segBytes = Files.size(seg0);
        String json = String.format(Locale.ROOT,
            "{\n" +
            "  \"partition_dir\": \"%s\",\n" +
            "  \"segment0_log\": \"%s\",\n" +
            "  \"segment0_bytes\": %d,\n" +
            "  \"num_records\": %d,\n" +
            "  \"num_batches\": %d,\n" +
            "  \"num_keys_space\": %d,\n" +
            "  \"unique_keys_seen\": %d,\n" +
            "  \"value_bytes\": %d,\n" +
            "  \"tombstone_pct\": %d,\n" +
            "  \"total_tombstones\": %d,\n" +
            "  \"records_per_batch\": %d,\n" +
            "  \"seed\": %d,\n" +
            "  \"sha256_all_records\": \"%s\",\n" +
            "  \"expected_compacted_total\": %d,\n" +
            "  \"expected_compacted_live\": %d,\n" +
            "  \"expected_compacted_tombstones\": %d,\n" +
            "  \"sha256_compacted_with_tombstones\": \"%s\",\n" +
            "  \"sha256_compacted_live_only\": \"%s\"\n" +
            "}\n",
            partDir, seg0, segBytes, numRecords, totalBatches, numKeys, latestByKey.size(),
            valueBytes, tombstonePct, tombstones, batchSize, seed,
            sha256Hex(allDigest), latestByKey.size(), latestLiveCount, latestTombCount,
            sha256Hex(compactWithTombDigest), sha256Hex(compactLiveOnlyDigest)
        );
        Files.writeString(outDir.resolve("golden_generate.json"), json);
        System.out.print(json);
    }

    static final class ScanOutcome {
        long batches;
        long records;
        long matchedRecords;
        long matchedValueBytes;
        String matchedSha256;
        String allSha256;
    }

    static ScanOutcome runSingleScan(File logFile, byte[] prefixBytes) throws Exception {
        ScanOutcome out = new ScanOutcome();
        MessageDigest allMd = MessageDigest.getInstance("SHA-256");
        MessageDigest matchMd = MessageDigest.getInstance("SHA-256");

        try (FileRecords fr = FileRecords.open(logFile, false)) {
            for (FileLogInputStream.FileChannelRecordBatch batch : fr.batches()) {
                // Full Kafka v2 CRC32C validation!
                batch.ensureValid();
                out.batches++;
                for (Record rec : batch) {
                    out.records++;
                    byte[] k = rec.hasKey() ? bufToBytes(rec.key()) : null;
                    byte[] v = rec.hasValue() ? bufToBytes(rec.value()) : null;
                    updateLongBE(allMd, rec.offset());
                    if (k == null) {
                        updateIntBE(allMd, -1);
                    } else {
                        updateIntBE(allMd, k.length);
                        allMd.update(k);
                    }
                    if (v == null) {
                        updateIntBE(allMd, -1);
                    } else {
                        updateIntBE(allMd, v.length);
                        allMd.update(v);
                    }

                    boolean match = (k != null && k.length >= prefixBytes.length);
                    if (match) {
                        for (int i = 0; i < prefixBytes.length; i++) {
                            if (k[i] != prefixBytes[i]) {
                                match = false;
                                break;
                            }
                        }
                    }
                    if (match) {
                        out.matchedRecords++;
                        if (v != null) {
                            out.matchedValueBytes += v.length;
                        }
                        updateLongBE(matchMd, rec.offset());
                        updateIntBE(matchMd, k.length);
                        matchMd.update(k);
                        if (v == null) {
                            updateIntBE(matchMd, -1);
                        } else {
                            updateIntBE(matchMd, v.length);
                            matchMd.update(v);
                        }
                    }
                }
            }
        }
        out.allSha256 = sha256Hex(allMd);
        out.matchedSha256 = sha256Hex(matchMd);
        return out;
    }

    static void cmdScan(String[] args) throws Exception {
        if (args.length < 5) {
            System.err.println("usage: scan <segment_log_file> <warmup_iters> <bench_iters> <key_prefix> <out_json>");
            System.exit(2);
        }
        File logFile = new File(args[0]);
        int warmup = Integer.parseInt(args[1]);
        int iters = Integer.parseInt(args[2]);
        String prefix = args[3];
        Path outJson = Path.of(args[4]);
        byte[] prefixBytes = prefix.getBytes(StandardCharsets.UTF_8);
        long fileBytes = logFile.length();

        ScanOutcome last = null;
        for (int i = 0; i < warmup; i++) {
            last = runSingleScan(logFile, prefixBytes);
        }

        double[] timesMs = new double[iters];
        for (int i = 0; i < iters; i++) {
            long t0 = System.nanoTime();
            last = runSingleScan(logFile, prefixBytes);
            timesMs[i] = (System.nanoTime() - t0) / 1e6;
        }
        Arrays.sort(timesMs);
        double medMs = timesMs[iters / 2];
        double mbPerSec = (fileBytes / (1024.0 * 1024.0)) / (medMs / 1000.0);
        double recPerSec = last.records / (medMs / 1000.0);
        long[] mem = readProcMemKiB();

        String json = String.format(Locale.ROOT,
            "{\n" +
            "  \"engine\": \"apache-kafka-4.4.0-filerecords\",\n" +
            "  \"java_version\": \"%s\",\n" +
            "  \"log_file\": \"%s\",\n" +
            "  \"file_bytes\": %d,\n" +
            "  \"key_prefix\": \"%s\",\n" +
            "  \"warmup_iters\": %d,\n" +
            "  \"bench_iters\": %d,\n" +
            "  \"batches\": %d,\n" +
            "  \"records\": %d,\n" +
            "  \"matched_records\": %d,\n" +
            "  \"matched_value_bytes\": %d,\n" +
            "  \"all_records_sha256\": \"%s\",\n" +
            "  \"matched_sha256\": \"%s\",\n" +
            "  \"median_ms\": %.3f,\n" +
            "  \"min_ms\": %.3f,\n" +
            "  \"max_ms\": %.3f,\n" +
            "  \"mb_per_sec\": %.2f,\n" +
            "  \"records_per_sec\": %.2f,\n" +
            "  \"vm_rss_mib\": %.2f,\n" +
            "  \"vm_hwm_mib\": %.2f\n" +
            "}\n",
            System.getProperty("java.version"), logFile, fileBytes, prefix, warmup, iters,
            last.batches, last.records, last.matchedRecords, last.matchedValueBytes,
            last.allSha256, last.matchedSha256, medMs, timesMs[0], timesMs[iters - 1],
            mbPerSec, recPerSec, mem[0] / 1024.0, mem[1] / 1024.0
        );
        Files.createDirectories(outJson.toAbsolutePath().getParent());
        Files.writeString(outJson, json);
        System.out.print(json);
    }

    static final class CompactSummary {
        long compactedBytes;
        long survivingRecords;
        long survivingLive;
        long survivingTombstones;
        String sha256WithTombstones;
        String sha256LiveOnly;
    }

    static CompactSummary summarizeCompactedDir(Path partDir) throws Exception {
        TreeMap<String, LatestRec> seen = new TreeMap<>();
        long totalRecs = 0;
        long compactedBytes = 0;
        try (Stream<Path> s = Files.list(partDir)) {
            Path[] logs = s.filter(p -> p.toString().endsWith(".log")).sorted().toArray(Path[]::new);
            for (Path lf : logs) {
                long sz = Files.size(lf);
                if (sz == 0) continue;
                compactedBytes += sz;
                try (FileRecords fr = FileRecords.open(lf.toFile(), false)) {
                    for (FileLogInputStream.FileChannelRecordBatch batch : fr.batches()) {
                        batch.ensureValid();
                        for (Record rec : batch) {
                            totalRecs++;
                            String k = new String(bufToBytes(rec.key()), StandardCharsets.UTF_8);
                            byte[] v = rec.hasValue() ? bufToBytes(rec.value()) : null;
                            seen.put(k, new LatestRec(rec.offset(), v));
                        }
                    }
                }
            }
        }
        MessageDigest withTomb = MessageDigest.getInstance("SHA-256");
        MessageDigest liveOnly = MessageDigest.getInstance("SHA-256");
        long live = 0, tomb = 0;
        for (Map.Entry<String, LatestRec> e : seen.entrySet()) {
            byte[] kb = e.getKey().getBytes(StandardCharsets.UTF_8);
            LatestRec lr = e.getValue();
            updateLongBE(withTomb, lr.offset);
            updateIntBE(withTomb, kb.length);
            withTomb.update(kb);
            if (lr.value == null) {
                updateIntBE(withTomb, -1);
                tomb++;
            } else {
                updateIntBE(withTomb, lr.value.length);
                withTomb.update(lr.value);
                live++;
                updateLongBE(liveOnly, lr.offset);
                updateIntBE(liveOnly, kb.length);
                liveOnly.update(kb);
                updateIntBE(liveOnly, lr.value.length);
                liveOnly.update(lr.value);
            }
        }
        CompactSummary cs = new CompactSummary();
        cs.compactedBytes = compactedBytes;
        cs.survivingRecords = totalRecs;
        cs.survivingLive = live;
        cs.survivingTombstones = tomb;
        cs.sha256WithTombstones = sha256Hex(withTomb);
        cs.sha256LiveOnly = sha256Hex(liveOnly);
        return cs;
    }

    static double runSingleCompact(Path srcPartDir, Path dstPartDir, int dedupeBufferBytes) throws Exception {
        copyDir(srcPartDir, dstPartDir);
        KafkaScheduler scheduler = new KafkaScheduler(1, true, "clean-sched-");
        scheduler.startup();
        BrokerTopicStats stats = new BrokerTopicStats();
        try (UnifiedLog log = openUnifiedLog(dstPartDir.toFile(), scheduler, stats)) {
            long firstUncleanable = log.activeSegment().baseOffset();
            SkimpyOffsetMap offsetMap = new SkimpyOffsetMap(dedupeBufferBytes);
            Throttler throttler = new Throttler(Double.MAX_VALUE, 100L, "cleaner-io", "bytes", Time.SYSTEM);
            Cleaner cleaner = new Cleaner(
                0,
                offsetMap,
                4 * 1024 * 1024, // ioBufferSize = 4 MiB
                16 * 1024 * 1024, // maxIoBufferSize = 16 MiB
                0.75,
                throttler,
                Time.SYSTEM,
                (TopicPartition tp) -> {}
            );
            LogToClean cleanable = new LogToClean(log, 0L, firstUncleanable, false);
            long t0 = System.nanoTime();
            cleaner.clean(cleanable);
            return (System.nanoTime() - t0) / 1e6;
        } finally {
            stats.close();
            scheduler.shutdown();
        }
    }

    static void cmdCompact(String[] args) throws Exception {
        if (args.length < 5) {
            System.err.println("usage: compact <src_partition_dir> <work_dir> <warmup_iters> <bench_iters> <out_json>");
            System.exit(2);
        }
        Path srcPartDir = Path.of(args[0]);
        Path workDir = Path.of(args[1]);
        int warmup = Integer.parseInt(args[2]);
        int iters = Integer.parseInt(args[3]);
        Path outJson = Path.of(args[4]);

        long inputBytes = Files.size(srcPartDir.resolve("00000000000000000000.log"));
        int dedupeBufBytes = 64 * 1024 * 1024; // 64 MiB SkimpyOffsetMap (supports >2M unique keys)

        Path runDir = workDir.resolve("bench-compact-0");
        for (int i = 0; i < warmup; i++) {
            runSingleCompact(srcPartDir, runDir, dedupeBufBytes);
        }

        double[] timesMs = new double[iters];
        for (int i = 0; i < iters; i++) {
            timesMs[i] = runSingleCompact(srcPartDir, runDir, dedupeBufBytes);
        }
        CompactSummary cs = summarizeCompactedDir(runDir);
        Arrays.sort(timesMs);
        double medMs = timesMs[iters / 2];
        double mbPerSec = (inputBytes / (1024.0 * 1024.0)) / (medMs / 1000.0);
        long[] mem = readProcMemKiB();

        String json = String.format(Locale.ROOT,
            "{\n" +
            "  \"engine\": \"apache-kafka-4.4.0-log-cleaner\",\n" +
            "  \"java_version\": \"%s\",\n" +
            "  \"src_partition_dir\": \"%s\",\n" +
            "  \"compacted_dir\": \"%s\",\n" +
            "  \"input_bytes\": %d,\n" +
            "  \"compacted_bytes\": %d,\n" +
            "  \"warmup_iters\": %d,\n" +
            "  \"bench_iters\": %d,\n" +
            "  \"surviving_records\": %d,\n" +
            "  \"surviving_live\": %d,\n" +
            "  \"surviving_tombstones\": %d,\n" +
            "  \"sha256_compacted_with_tombstones\": \"%s\",\n" +
            "  \"sha256_compacted_live_only\": \"%s\",\n" +
            "  \"median_ms\": %.3f,\n" +
            "  \"min_ms\": %.3f,\n" +
            "  \"max_ms\": %.3f,\n" +
            "  \"input_mb_per_sec\": %.2f,\n" +
            "  \"vm_rss_mib\": %.2f,\n" +
            "  \"vm_hwm_mib\": %.2f\n" +
            "}\n",
            System.getProperty("java.version"), srcPartDir, runDir, inputBytes, cs.compactedBytes,
            warmup, iters, cs.survivingRecords, cs.survivingLive, cs.survivingTombstones,
            cs.sha256WithTombstones, cs.sha256LiveOnly, medMs, timesMs[0], timesMs[iters - 1],
            mbPerSec, mem[0] / 1024.0, mem[1] / 1024.0
        );
        Files.createDirectories(outJson.toAbsolutePath().getParent());
        Files.writeString(outJson, json);
        System.out.print(json);
    }

    static void cmdVerifyCompacted(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("usage: verify-compacted <partition_dir_with_log>");
            System.exit(2);
        }
        CompactSummary cs = summarizeCompactedDir(Path.of(args[0]));
        System.out.printf(Locale.ROOT,
            "{\n  \"compacted_bytes\": %d,\n  \"surviving_records\": %d,\n  \"surviving_live\": %d,\n  \"surviving_tombstones\": %d,\n  \"sha256_compacted_with_tombstones\": \"%s\",\n  \"sha256_compacted_live_only\": \"%s\"\n}\n",
            cs.compactedBytes, cs.survivingRecords, cs.survivingLive, cs.survivingTombstones,
            cs.sha256WithTombstones, cs.sha256LiveOnly
        );
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("usage: KafkaLogBench <generate|scan|compact|verify-compacted> ...");
            System.exit(2);
        }
        String[] rest = Arrays.copyOfRange(args, 1, args.length);
        switch (args[0]) {
            case "generate" -> cmdGenerate(rest);
            case "scan" -> cmdScan(rest);
            case "compact" -> cmdCompact(rest);
            case "verify-compacted" -> cmdVerifyCompacted(rest);
            default -> {
                System.err.println("unknown subcommand: " + args[0]);
                System.exit(2);
            }
        }
    }
}
