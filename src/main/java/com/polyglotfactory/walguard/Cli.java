package com.polyglotfactory.walguard;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

/**
 * Command-line interface for write-amplification monitoring, WAL inspection/repair,
 * and a bounded live on-disk comparison demo.
 */
public final class Cli {

    private Cli() {
    }

    public static void main(String[] args) {
        int code = run(args, System.out, System.err);
        if (code != 0) {
            System.exit(code);
        }
    }

    public static int run(String[] args, PrintStream out, PrintStream err) {
        if (args.length == 0 || isHelp(args[0])) {
            printUsage(out);
            return 0;
        }
        String command = args[0];
        String[] rest = java.util.Arrays.copyOfRange(args, 1, args.length);
        try {
            return switch (command) {
                case "analyze" -> runAnalyze(rest, out);
                case "wal-status" -> runWalStatus(rest, out);
                case "demo" -> runDemo(rest, out);
                default -> {
                    err.println("Unknown command: " + command);
                    printUsage(err);
                    yield 1;
                }
            };
        } catch (IllegalArgumentException ex) {
            err.println("Error: " + ex.getMessage());
            return 1;
        } catch (IllegalStateException ex) {
            err.println("Integrity failure: " + ex.getMessage());
            return 2;
        } catch (IOException ex) {
            err.println("I/O error: " + ex.getMessage());
            return 1;
        }
    }

    private static int runAnalyze(String[] args, PrintStream out) throws IOException {
        ParsedArgs parsed = ParsedArgs.parse(args, Map.of(
                "--input", true,
                "--max-wa", true,
                "--min-bytes", true,
                "--max-bps", true,
                "--max-rewrites", true,
                "--window-sec", true,
                "--cooldown-ms", true,
                "--dry-run", false
        ));
        String inputRaw = parsed.requireValue("--input");
        Path inputPath = Path.of(inputRaw);
        if (!Files.isRegularFile(inputPath)) {
            throw new IllegalArgumentException("Input JSONL file not found: " + inputPath);
        }

        BreakerConfig defaults = BreakerConfig.defaults();
        BreakerConfig config = new BreakerConfig(
                parsed.doubleOrDefault("--max-wa", defaults.maxAmplificationRatio()),
                parsed.longOrDefault("--min-bytes", defaults.minBytesBeforeTrip()),
                parsed.longOrDefault("--max-bps", defaults.maxBytesPerSecond()),
                parsed.intOrDefault("--max-rewrites", defaults.maxRewriteBursts()),
                parsed.intOrDefault("--window-sec", defaults.windowSeconds()),
                parsed.longOrDefault("--cooldown-ms", defaults.cooldownMs()),
                defaults.halfOpenSuccesses()
        );
        boolean dryRun = parsed.hasFlag("--dry-run");

        WriteAmplificationMonitor monitor = new WriteAmplificationMonitor(config);
        BreakerVerdict lastVerdict = null;
        int sampleCount = 0;

        List<String> lines = Files.readAllLines(inputPath, StandardCharsets.UTF_8);
        for (int i = 0; i < lines.size(); i++) {
            String trimmed = lines.get(i).trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            Map<String, Object> obj;
            try {
                obj = JsonMini.parseObject(trimmed);
            } catch (IllegalArgumentException ex) {
                throw new IllegalArgumentException("Malformed JSON on line " + (i + 1) + ": " + ex.getMessage(), ex);
            }
            WriteSample sample = new WriteSample(
                    JsonMini.requireLong(obj, "timestampMs"),
                    JsonMini.requireLong(obj, "bytesWritten"),
                    JsonMini.requireLong(obj, "logicalSizeBytes"),
                    JsonMini.optionalBoolean(obj, "fullRewrite", false),
                    JsonMini.requireString(obj, "source")
            );
            lastVerdict = monitor.record(sample);
            sampleCount++;
        }

        if (sampleCount == 0) {
            throw new IllegalArgumentException("Input JSONL file contains no write samples: " + inputPath);
        }

        boolean enforced = !dryRun;
        String payload = "{"
                + "\"samplesProcessed\":" + sampleCount
                + ",\"dryRun\":" + dryRun
                + ",\"enforced\":" + enforced
                + ",\"verdict\":" + lastVerdict.toJson()
                + "}";
        out.println(payload);

        if (lastVerdict.tripped() && enforced) {
            return 2;
        }
        return 0;
    }

    private static int runWalStatus(String[] args, PrintStream out) throws IOException {
        ParsedArgs parsed = ParsedArgs.parse(args, Map.of(
                "--dir", true,
                "--repair", false,
                "--strict", false
        ));
        Path dir = Path.of(parsed.requireValue("--dir"));
        boolean repair = parsed.hasFlag("--repair");
        boolean strict = parsed.hasFlag("--strict");
        if (repair && strict) {
            throw new IllegalArgumentException("--repair and --strict are mutually exclusive");
        }

        WalStore.RecoveryMode mode = repair
                ? WalStore.RecoveryMode.REPAIR
                : (strict ? WalStore.RecoveryMode.STRICT : WalStore.RecoveryMode.INSPECT);

        try (WalStore store = WalStore.open(dir, mode, true)) {
            WalRecoveryReport report = store.recoveryReport();
            String json = "{"
                    + "\"mode\":" + JsonMini.quote(mode.name())
                    + ",\"walBytes\":" + store.walFileSizeBytes()
                    + ",\"snapshotBytes\":" + store.snapshotFileSizeBytes()
                    + ",\"report\":" + report.toJson()
                    + "}";
            out.println(json);
            if (!repair && (report.truncatedTornTail() || report.crcMismatches() > 0)) {
                return 2;
            }
            return 0;
        }
    }

    private static int runDemo(String[] args, PrintStream out) throws IOException {
        ParsedArgs parsed = ParsedArgs.parse(args, Map.of(
                "--steps", true,
                "--payload-bytes", true,
                "--keep-dir", true
        ));
        int steps = parsed.intOrDefault("--steps", 24);
        int payloadBytes = parsed.intOrDefault("--payload-bytes", 1024);
        if (steps < 2 || steps > 2000) {
            throw new IllegalArgumentException("--steps must be between 2 and 2000");
        }
        if (payloadBytes < 64 || payloadBytes > 65536) {
            throw new IllegalArgumentException("--payload-bytes must be between 64 and 65536");
        }

        String keepDirRaw = parsed.optionalValue("--keep-dir");
        boolean cleanup = keepDirRaw == null;
        Path workDir = cleanup
                ? Files.createTempDirectory("java-agent-wal-guard-demo-")
                : Path.of(keepDirRaw).toAbsolutePath().normalize();
        Files.createDirectories(workDir);

        try {
            String filler = "x".repeat(payloadBytes);
            Path naiveFile = workDir.resolve("naive_state.json");
            Map<String, String> naiveState = new LinkedHashMap<>();
            long naiveBytesWritten = 0L;
            long naiveStartNs = System.nanoTime();
            BreakerConfig demoConfig = new BreakerConfig(
                    5.0,
                    payloadBytes * 2L,
                    500L * 1024L * 1024L,
                    5,
                    60,
                    30_000L,
                    2
            );
            WriteAmplificationMonitor naiveMonitor = new WriteAmplificationMonitor(demoConfig);
            BreakerVerdict naiveLast = null;

            for (int i = 1; i <= steps; i++) {
                String key = "step-" + i;
                naiveState.put(key, filler);
                byte[] fullJson = (JsonMini.formatStringMap(naiveState) + "\n").getBytes(StandardCharsets.UTF_8);
                try (FileChannel ch = FileChannel.open(
                        naiveFile,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.WRITE,
                        StandardOpenOption.TRUNCATE_EXISTING
                )) {
                    ByteBuffer buf = ByteBuffer.wrap(fullJson);
                    while (buf.hasRemaining()) {
                        ch.write(buf);
                    }
                    ch.force(true);
                }
                naiveBytesWritten += fullJson.length;
                naiveLast = naiveMonitor.record(new WriteSample(
                        i * 1000L,
                        fullJson.length,
                        fullJson.length,
                        i > 1,
                        "naive_state.json"
                ));
            }
            long naiveElapsedMs = (System.nanoTime() - naiveStartNs) / 1_000_000L;
            long naiveFinalLogical = Files.size(naiveFile);

            Path walDir = workDir.resolve("wal");
            long walStartNs = System.nanoTime();
            long walBytesWrittenBeforeCompact;
            long walLogicalFinal;
            WalStore.CompactionResult compaction;
            try (WalStore store = WalStore.open(walDir, WalStore.RecoveryMode.REPAIR, true)) {
                for (int i = 1; i <= steps; i++) {
                    String key = "step-" + i;
                    String stepVal = "{\"v\":" + JsonMini.quote(filler) + "}";
                    store.runIdempotent(key, () -> stepVal);
                }
                walBytesWrittenBeforeCompact = store.physicalBytesWritten();
                walLogicalFinal = store.walFileSizeBytes();
                compaction = store.compactSnapshot();
            }

            // Simulate a 5-byte torn frame left at EOF by an abrupt crash.
            Path walFile = walDir.resolve(WalStore.WAL_FILE_NAME);
            Files.write(walFile, new byte[]{0x57, 0x41, 0x4C, 0x31, 0x00}, StandardOpenOption.APPEND);

            WalRecoveryReport recovered;
            AtomicInteger reExecuted = new AtomicInteger(0);
            try (WalStore reopened = WalStore.open(walDir, WalStore.RecoveryMode.REPAIR, true)) {
                recovered = reopened.recoveryReport();
                for (int i = 1; i <= steps; i++) {
                    String key = "step-" + i;
                    reopened.runIdempotent(key, () -> {
                        reExecuted.incrementAndGet();
                        return "{}";
                    });
                }
            }
            long walElapsedMs = (System.nanoTime() - walStartNs) / 1_000_000L;

            double naiveWa = (double) naiveBytesWritten / Math.max(1L, naiveFinalLogical);
            double walWa = (double) walBytesWrittenBeforeCompact / Math.max(1L, walLogicalFinal);
            double byteReductionFactor = (double) naiveBytesWritten / Math.max(1L, walBytesWrittenBeforeCompact);

            String result = "{"
                    + "\"steps\":" + steps
                    + ",\"payloadBytes\":" + payloadBytes
                    + ",\"naive\":{"
                    + "\"bytesWritten\":" + naiveBytesWritten
                    + ",\"finalLogicalBytes\":" + naiveFinalLogical
                    + ",\"amplificationRatio\":" + JsonMini.formatDouble(naiveWa)
                    + ",\"elapsedMs\":" + naiveElapsedMs
                    + ",\"breakerState\":" + JsonMini.quote(naiveLast.state().name())
                    + ",\"tripped\":" + naiveLast.tripped()
                    + "}"
                    + ",\"wal\":{"
                    + "\"bytesWrittenBeforeCompact\":" + walBytesWrittenBeforeCompact
                    + ",\"finalWalBytesBeforeCompact\":" + walLogicalFinal
                    + ",\"amplificationRatioBeforeCompact\":" + JsonMini.formatDouble(walWa)
                    + ",\"snapshotBytes\":" + compaction.snapshotBytes()
                    + ",\"walBytesAfterCompact\":" + compaction.walBytesAfter()
                    + ",\"tornTailBytesDiscarded\":" + recovered.tornTailBytesDiscarded()
                    + ",\"committedRecovered\":" + recovered.committedStepKeys().size()
                    + ",\"reExecutedStepsOnReplay\":" + reExecuted.get()
                    + ",\"elapsedMs\":" + walElapsedMs
                    + "}"
                    + ",\"naiveToWalWriteRatio\":" + JsonMini.formatDouble(byteReductionFactor)
                    + "}";
            out.println(result);
            return 0;
        } finally {
            if (cleanup) {
                deleteRecursively(workDir);
            }
        }
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(root)) {
            for (Path path : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }

    private static boolean isHelp(String arg) {
        return "-h".equals(arg) || "--help".equals(arg) || "help".equals(arg);
    }

    private static void printUsage(PrintStream stream) {
        stream.println("Usage:");
        stream.println("  java -jar java-agent-wal-guard-0.1.0.jar analyze --input <events.jsonl> [--max-wa <ratio>] [--min-bytes <n>] [--max-bps <n>] [--max-rewrites <n>] [--window-sec <n>] [--cooldown-ms <n>] [--dry-run]");
        stream.println("  java -jar java-agent-wal-guard-0.1.0.jar wal-status --dir <wal-dir> [--repair | --strict]");
        stream.println("  java -jar java-agent-wal-guard-0.1.0.jar demo [--steps <n>] [--payload-bytes <n>] [--keep-dir <path>]");
    }

    private static final class ParsedArgs {
        private final Map<String, String> values = new HashMap<>();

        static ParsedArgs parse(String[] args, Map<String, Boolean> spec) {
            ParsedArgs parsed = new ParsedArgs();
            for (int i = 0; i < args.length; i++) {
                String token = args[i];
                Boolean takesValue = spec.get(token);
                if (takesValue == null) {
                    throw new IllegalArgumentException("Unknown option: " + token);
                }
                if (takesValue) {
                    if (i + 1 >= args.length) {
                        throw new IllegalArgumentException("Missing value for option: " + token);
                    }
                    parsed.values.put(token, args[++i]);
                } else {
                    parsed.values.put(token, "true");
                }
            }
            return parsed;
        }

        boolean hasFlag(String key) {
            return values.containsKey(key);
        }

        String requireValue(String key) {
            String val = values.get(key);
            if (val == null || val.isBlank()) {
                throw new IllegalArgumentException("Missing required option: " + key);
            }
            return val;
        }

        String optionalValue(String key) {
            return values.get(key);
        }

        double doubleOrDefault(String key, double def) {
            String val = values.get(key);
            if (val == null) {
                return def;
            }
            try {
                return Double.parseDouble(val);
            } catch (NumberFormatException ex) {
                throw new IllegalArgumentException("Invalid number for " + key + ": " + val, ex);
            }
        }

        long longOrDefault(String key, long def) {
            String val = values.get(key);
            if (val == null) {
                return def;
            }
            try {
                return Long.parseLong(val);
            } catch (NumberFormatException ex) {
                throw new IllegalArgumentException("Invalid integer for " + key + ": " + val, ex);
            }
        }

        int intOrDefault(String key, int def) {
            String val = values.get(key);
            if (val == null) {
                return def;
            }
            try {
                return Integer.parseInt(val);
            } catch (NumberFormatException ex) {
                throw new IllegalArgumentException("Invalid integer for " + key + ": " + val, ex);
            }
        }
    }
}
