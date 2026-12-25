import org.apache.kafka.common.record.internal.FileLogInputStream;
import org.apache.kafka.common.record.internal.FileRecords;
import org.apache.kafka.common.record.internal.Record;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Locale;

/**
 * Independent verifier audit harness (read-only, lives solely in verify-report/):
 * Runs unmodified Apache Kafka 4.4.0 FileRecords + batch.ensureValid() (CRC32C) +
 * zigzag-varint Record decode + zero-copy ByteBuffer key-prefix check WITHOUT SHA-256,
 * performing the exact same logical work as `kafka-blood-log scan` inside the timed loop.
 */
public class FairJavaScan {
    static long[] readProcMemKiB() {
        long rss = 0, hwm = 0;
        try {
            for (String line : Files.readAllLines(Path.of("/proc/self/status"))) {
                if (line.startsWith("VmRSS:")) rss = Long.parseLong(line.trim().split("\\s+")[1]);
                else if (line.startsWith("VmHWM:")) hwm = Long.parseLong(line.trim().split("\\s+")[1]);
            }
        } catch (Exception ignored) {}
        return new long[]{rss, hwm};
    }

    static long[] scanOnce(File logFile, byte[] prefix) throws Exception {
        long batches = 0, records = 0, matched = 0, keyBytes = 0, valBytes = 0, tombstones = 0;
        try (FileRecords fr = FileRecords.open(logFile, false)) {
            for (FileLogInputStream.FileChannelRecordBatch batch : fr.batches()) {
                batch.ensureValid();
                batches++;
                for (Record rec : batch) {
                    records++;
                    int klen = rec.keySize();
                    int vlen = rec.valueSize();
                    if (klen > 0) keyBytes += klen;
                    if (vlen > 0) valBytes += vlen;
                    else if (vlen < 0) tombstones++;
                    if (klen >= prefix.length) {
                        ByteBuffer kb = rec.key();
                        int p = kb.position();
                        boolean ok = true;
                        for (int i = 0; i < prefix.length; i++) {
                            if (kb.get(p + i) != prefix[i]) {
                                ok = false;
                                break;
                            }
                        }
                        if (ok) matched++;
                    }
                }
            }
        }
        return new long[]{batches, records, matched, keyBytes, valBytes, tombstones};
    }

    public static void main(String[] args) throws Exception {
        File logFile = new File(args[0]);
        int warmup = Integer.parseInt(args[1]);
        int iters = Integer.parseInt(args[2]);
        byte[] prefix = args[3].getBytes(StandardCharsets.UTF_8);
        Path outJson = Path.of(args[4]);
        long fileBytes = logFile.length();

        long[] st = null;
        for (int i = 0; i < warmup; i++) st = scanOnce(logFile, prefix);

        double[] timesMs = new double[iters];
        for (int i = 0; i < iters; i++) {
            long t0 = System.nanoTime();
            st = scanOnce(logFile, prefix);
            timesMs[i] = (System.nanoTime() - t0) / 1e6;
        }
        Arrays.sort(timesMs);
        double medMs = timesMs[iters / 2];
        double mbPerSec = (fileBytes / (1024.0 * 1024.0)) / (medMs / 1000.0);
        long[] mem = readProcMemKiB();

        String json = String.format(Locale.ROOT,
            "{\n" +
            "  \"engine\": \"apache-kafka-4.4.0-filerecords-nosha256-fair\",\n" +
            "  \"file_bytes\": %d,\n" +
            "  \"warmup_iters\": %d,\n" +
            "  \"bench_iters\": %d,\n" +
            "  \"batches\": %d,\n" +
            "  \"records\": %d,\n" +
            "  \"matched_records\": %d,\n" +
            "  \"key_bytes\": %d,\n" +
            "  \"val_bytes\": %d,\n" +
            "  \"tombstones\": %d,\n" +
            "  \"median_ms\": %.3f,\n" +
            "  \"min_ms\": %.3f,\n" +
            "  \"max_ms\": %.3f,\n" +
            "  \"mb_per_sec\": %.2f,\n" +
            "  \"vm_rss_mib\": %.2f,\n" +
            "  \"vm_hwm_mib\": %.2f\n" +
            "}\n",
            fileBytes, warmup, iters, st[0], st[1], st[2], st[3], st[4], st[5],
            medMs, timesMs[0], timesMs[iters - 1], mbPerSec, mem[0] / 1024.0, mem[1] / 1024.0
        );
        Files.writeString(outJson, json);
        System.out.print(json);
    }
}
