package com.polyglotfactory.walguard;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.zip.CRC32;

/**
 * Append-only binary-framed, CRC32-verified WAL checkpoint store with crash tail recovery,
 * idempotent step execution, and atomic snapshot compaction.
 *
 * <p>Wire format per frame:
 * {@code [MAGIC:4B "WAL1"][LENGTH:4B BE][CRC32:4B BE][UTF-8 JSON payload: LENGTH bytes]}.
 */
public final class WalStore implements AutoCloseable {

    public static final int FRAME_MAGIC = 0x57414C31; // "WAL1"
    public static final int HEADER_BYTES = 12;
    public static final int MAX_FRAME_BYTES = 4 * 1024 * 1024;
    public static final String WAL_FILE_NAME = "wal.log";
    public static final String SNAPSHOT_FILE_NAME = "snapshot.json";

    public enum RecoveryMode {
        REPAIR,
        INSPECT,
        STRICT
    }

    private final Path directory;
    private final Path walPath;
    private final Path snapshotPath;
    private final RecoveryMode mode;
    private final boolean syncOnWrite;

    private FileChannel walChannel;
    private long sequence = 0L;
    private long physicalBytesWritten = 0L;
    private boolean closed = false;

    private final Set<String> committedStepKeys = new LinkedHashSet<>();
    private final Set<String> uncommittedStepKeys = new LinkedHashSet<>();
    private final Map<String, String> stateSnapshot = new LinkedHashMap<>();
    private final WalRecoveryReport recoveryReport;

    private WalStore(
            Path directory,
            RecoveryMode mode,
            boolean syncOnWrite,
            LoadedState loaded,
            FileChannel walChannel
    ) {
        this.directory = directory;
        this.walPath = directory.resolve(WAL_FILE_NAME);
        this.snapshotPath = directory.resolve(SNAPSHOT_FILE_NAME);
        this.mode = mode;
        this.syncOnWrite = syncOnWrite;
        this.sequence = loaded.lastSequence;
        this.committedStepKeys.addAll(loaded.committed);
        this.uncommittedStepKeys.addAll(loaded.uncommitted);
        this.stateSnapshot.putAll(loaded.state);
        this.recoveryReport = loaded.report;
        this.walChannel = walChannel;
    }

    public static WalStore open(Path directory) throws IOException {
        return open(directory, RecoveryMode.REPAIR, true);
    }

    public static WalStore open(Path directory, RecoveryMode mode, boolean syncOnWrite) throws IOException {
        if (directory == null) {
            throw new IllegalArgumentException("directory must not be null");
        }
        if (mode == null) {
            throw new IllegalArgumentException("mode must not be null");
        }
        Path normalized = directory.toAbsolutePath().normalize();
        if (mode != RecoveryMode.INSPECT) {
            Files.createDirectories(normalized);
        } else if (!Files.exists(normalized)) {
            throw new IOException("WAL directory does not exist: " + normalized);
        }

        Path snapshotPath = normalized.resolve(SNAPSHOT_FILE_NAME);
        Path walPath = normalized.resolve(WAL_FILE_NAME);

        LoadedState loaded = loadAndRecover(snapshotPath, walPath, mode);
        if (mode == RecoveryMode.STRICT
                && (loaded.report.truncatedTornTail() || loaded.report.crcMismatches() > 0)) {
            throw new IllegalStateException(
                    "WAL integrity check failed in STRICT mode: tornTailBytes="
                            + loaded.report.tornTailBytesDiscarded()
                            + ", crcMismatches=" + loaded.report.crcMismatches());
        }

        FileChannel channel = null;
        if (mode != RecoveryMode.INSPECT) {
            channel = FileChannel.open(
                    walPath,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.READ,
                    StandardOpenOption.WRITE
            );
            channel.position(channel.size());
        }

        return new WalStore(normalized, mode, syncOnWrite, loaded, channel);
    }

    public WalRecoveryReport recoveryReport() {
        return recoveryReport;
    }

    public long currentSequence() {
        return sequence;
    }

    public long physicalBytesWritten() {
        return physicalBytesWritten;
    }

    public Path walPath() {
        return walPath;
    }

    public Path snapshotPath() {
        return snapshotPath;
    }

    public long walFileSizeBytes() throws IOException {
        return Files.exists(walPath) ? Files.size(walPath) : 0L;
    }

    public long snapshotFileSizeBytes() throws IOException {
        return Files.exists(snapshotPath) ? Files.size(snapshotPath) : 0L;
    }

    public boolean isCommitted(String stepKey) {
        return committedStepKeys.contains(stepKey);
    }

    public String getCommittedPayload(String stepKey) {
        return stateSnapshot.get(stepKey);
    }

    public Set<String> committedStepKeys() {
        return Set.copyOf(committedStepKeys);
    }

    public Set<String> uncommittedStepKeys() {
        return Set.copyOf(uncommittedStepKeys);
    }

    public synchronized WalRecord begin(String stepKey, String payloadJson) throws IOException {
        ensureWritable();
        validateStepKey(stepKey);
        WalRecord record = new WalRecord(++sequence, System.currentTimeMillis(), WalRecordType.BEGIN, stepKey, payloadJson);
        appendFrame(walChannel, record);
        if (!committedStepKeys.contains(stepKey)) {
            uncommittedStepKeys.add(stepKey);
        }
        return record;
    }

    public synchronized WalRecord commit(String stepKey, String payloadJson) throws IOException {
        ensureWritable();
        validateStepKey(stepKey);
        String normalizedPayload = payloadJson == null ? "" : payloadJson;
        WalRecord record = new WalRecord(++sequence, System.currentTimeMillis(), WalRecordType.COMMIT, stepKey, normalizedPayload);
        appendFrame(walChannel, record);
        uncommittedStepKeys.remove(stepKey);
        committedStepKeys.add(stepKey);
        stateSnapshot.put(stepKey, normalizedPayload);
        return record;
    }

    public synchronized WalRecord abort(String stepKey, String payloadJson) throws IOException {
        ensureWritable();
        validateStepKey(stepKey);
        WalRecord record = new WalRecord(++sequence, System.currentTimeMillis(), WalRecordType.ABORT, stepKey, payloadJson);
        appendFrame(walChannel, record);
        uncommittedStepKeys.remove(stepKey);
        return record;
    }

    /**
     * Executes {@code action} at most once per {@code stepKey} across restarts.
     * If {@code stepKey} is already committed, returns the previously committed payload without invoking {@code action}.
     */
    public synchronized IdempotentResult runIdempotent(String stepKey, Supplier<String> action) throws IOException {
        ensureWritable();
        validateStepKey(stepKey);
        if (action == null) {
            throw new IllegalArgumentException("action must not be null");
        }
        if (committedStepKeys.contains(stepKey)) {
            return new IdempotentResult(true, stateSnapshot.get(stepKey), sequence);
        }
        begin(stepKey, "{}");
        final String resultPayload;
        try {
            resultPayload = action.get();
        } catch (RuntimeException ex) {
            abort(stepKey, "{\"error\":" + JsonMini.quote(String.valueOf(ex.getMessage())) + "}");
            throw ex;
        }
        WalRecord committed = commit(stepKey, resultPayload == null ? "" : resultPayload);
        return new IdempotentResult(false, committed.payloadJson(), committed.sequence());
    }

    /**
     * Atomically writes {@code snapshot.json} (temp + fsync + atomic move) and replaces
     * {@code wal.log} with a single compacted {@code SNAPSHOT} marker frame.
     */
    public synchronized CompactionResult compactSnapshot() throws IOException {
        ensureWritable();
        long walBytesBefore = walFileSizeBytes();
        long nextSeq = sequence + 1;

        String snapshotJson = "{"
                + "\"schemaVersion\":1"
                + ",\"lastSequence\":" + nextSeq
                + ",\"committed\":" + JsonMini.formatStringMap(stateSnapshot)
                + "}\n";
        byte[] snapshotBytes = snapshotJson.getBytes(StandardCharsets.UTF_8);
        writeFileAtomic(snapshotPath, snapshotBytes);
        physicalBytesWritten = Math.addExact(physicalBytesWritten, snapshotBytes.length);

        WalRecord marker = new WalRecord(
                nextSeq,
                System.currentTimeMillis(),
                WalRecordType.SNAPSHOT,
                "",
                "{\"committedCount\":" + committedStepKeys.size() + "}"
        );
        byte[] frameBytes = encodeFrame(marker);

        Path tmpWal = Files.createTempFile(directory, ".wal.", ".tmp");
        try {
            try (FileChannel tmpChannel = FileChannel.open(
                    tmpWal,
                    StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING
            )) {
                writeAll(tmpChannel, ByteBuffer.wrap(frameBytes));
                if (syncOnWrite) {
                    tmpChannel.force(true);
                }
            }
            if (walChannel != null && walChannel.isOpen()) {
                walChannel.close();
            }
            atomicReplace(tmpWal, walPath);
        } catch (IOException | RuntimeException ex) {
            Files.deleteIfExists(tmpWal);
            reopenWalChannel();
            throw ex;
        }

        physicalBytesWritten = Math.addExact(physicalBytesWritten, frameBytes.length);
        sequence = nextSeq;
        uncommittedStepKeys.clear();
        reopenWalChannel();

        long walBytesAfter = walFileSizeBytes();
        return new CompactionResult(nextSeq, committedStepKeys.size(), walBytesBefore, walBytesAfter, snapshotBytes.length);
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        if (walChannel != null && walChannel.isOpen()) {
            walChannel.close();
        }
    }

    private void reopenWalChannel() throws IOException {
        walChannel = FileChannel.open(
                walPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE
        );
        walChannel.position(walChannel.size());
    }

    private void ensureWritable() {
        if (closed) {
            throw new IllegalStateException("WalStore is closed");
        }
        if (mode == RecoveryMode.INSPECT) {
            throw new IllegalStateException("WalStore is open in read-only INSPECT mode");
        }
    }

    private static void validateStepKey(String stepKey) {
        if (stepKey == null || stepKey.isBlank()) {
            throw new IllegalArgumentException("stepKey must be non-blank");
        }
    }

    private void appendFrame(FileChannel channel, WalRecord record) throws IOException {
        byte[] frameBytes = encodeFrame(record);
        channel.position(channel.size());
        writeAll(channel, ByteBuffer.wrap(frameBytes));
        if (syncOnWrite) {
            channel.force(true);
        }
        physicalBytesWritten = Math.addExact(physicalBytesWritten, frameBytes.length);
    }

    public static byte[] encodeFrame(WalRecord record) {
        byte[] payload = record.toPayloadJsonLine().getBytes(StandardCharsets.UTF_8);
        if (payload.length == 0 || payload.length > MAX_FRAME_BYTES) {
            throw new IllegalArgumentException("WAL payload exceeds allowed frame size: " + payload.length);
        }
        CRC32 crc = new CRC32();
        crc.update(payload);
        ByteBuffer buf = ByteBuffer.allocate(HEADER_BYTES + payload.length);
        buf.putInt(FRAME_MAGIC);
        buf.putInt(payload.length);
        buf.putInt((int) crc.getValue());
        buf.put(payload);
        return buf.array();
    }

    private static void writeFileAtomic(Path target, byte[] content) throws IOException {
        Path tmp = Files.createTempFile(target.getParent(), "." + target.getFileName() + ".", ".tmp");
        try {
            try (FileChannel ch = FileChannel.open(
                    tmp,
                    StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING
            )) {
                writeAll(ch, ByteBuffer.wrap(content));
                ch.force(true);
            }
            atomicReplace(tmp, target);
        } catch (IOException | RuntimeException ex) {
            Files.deleteIfExists(tmp);
            throw ex;
        }
    }

    private static void atomicReplace(Path tmp, Path target) throws IOException {
        try {
            Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException ex) {
            Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static void writeAll(FileChannel channel, ByteBuffer buffer) throws IOException {
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }
    }

    private static int readFully(FileChannel channel, ByteBuffer buffer) throws IOException {
        int total = 0;
        while (buffer.hasRemaining()) {
            int n = channel.read(buffer);
            if (n < 0) {
                break;
            }
            total += n;
        }
        return total;
    }

    private static LoadedState loadAndRecover(Path snapshotPath, Path walPath, RecoveryMode mode) throws IOException {
        long lastSequence = 0L;
        long recordsReplayed = 0L;
        int tornTailBytes = 0;
        boolean truncatedTail = false;
        int crcMismatches = 0;
        boolean repaired = false;

        Set<String> committed = new LinkedHashSet<>();
        Set<String> uncommitted = new LinkedHashSet<>();
        Map<String, String> state = new LinkedHashMap<>();

        if (Files.exists(snapshotPath)) {
            String raw = Files.readString(snapshotPath, StandardCharsets.UTF_8);
            if (!raw.isBlank()) {
                Map<String, Object> snapObj = JsonMini.parseObject(raw);
                lastSequence = Math.max(lastSequence, JsonMini.requireLong(snapObj, "lastSequence"));
                Object committedObj = snapObj.get("committed");
                if (!(committedObj instanceof Map<?, ?> rawMap)) {
                    throw new IllegalStateException("snapshot.json field 'committed' must be an object");
                }
                for (Map.Entry<?, ?> entry : rawMap.entrySet()) {
                    if (!(entry.getKey() instanceof String key) || !(entry.getValue() instanceof String val)) {
                        throw new IllegalStateException("snapshot.json 'committed' must map strings to strings");
                    }
                    committed.add(key);
                    state.put(key, val);
                }
            }
        }

        if (Files.exists(walPath)) {
            OpenOptionPair options = mode == RecoveryMode.REPAIR
                    ? new OpenOptionPair(true)
                    : new OpenOptionPair(false);
            try (FileChannel ch = options.open(walPath)) {
                long fileSize = ch.size();
                long pos = 0L;
                ByteBuffer header = ByteBuffer.allocate(HEADER_BYTES);
                while (pos < fileSize) {
                    long remaining = fileSize - pos;
                    if (remaining < HEADER_BYTES) {
                        truncatedTail = true;
                        tornTailBytes = toClampedInt(remaining);
                        break;
                    }
                    ch.position(pos);
                    header.clear();
                    int readHeader = readFully(ch, header);
                    if (readHeader < HEADER_BYTES) {
                        truncatedTail = true;
                        tornTailBytes = toClampedInt(remaining);
                        break;
                    }
                    header.flip();
                    int magic = header.getInt();
                    int payloadLen = header.getInt();
                    int storedCrc = header.getInt();

                    if (magic != FRAME_MAGIC || payloadLen <= 0 || payloadLen > MAX_FRAME_BYTES) {
                        truncatedTail = true;
                        tornTailBytes = toClampedInt(remaining);
                        break;
                    }
                    if (remaining < (long) HEADER_BYTES + payloadLen) {
                        truncatedTail = true;
                        tornTailBytes = toClampedInt(remaining);
                        break;
                    }

                    ByteBuffer payloadBuf = ByteBuffer.allocate(payloadLen);
                    int readPayload = readFully(ch, payloadBuf);
                    if (readPayload < payloadLen) {
                        truncatedTail = true;
                        tornTailBytes = toClampedInt(remaining);
                        break;
                    }
                    byte[] payloadBytes = payloadBuf.array();
                    CRC32 crc = new CRC32();
                    crc.update(payloadBytes);
                    if ((int) crc.getValue() != storedCrc) {
                        crcMismatches++;
                        truncatedTail = true;
                        tornTailBytes = toClampedInt(remaining);
                        break;
                    }

                    String line = new String(payloadBytes, StandardCharsets.UTF_8);
                    WalRecord record;
                    try {
                        record = parseRecord(line);
                    } catch (IllegalArgumentException ex) {
                        truncatedTail = true;
                        tornTailBytes = toClampedInt(remaining);
                        break;
                    }

                    recordsReplayed++;
                    if (record.sequence() > lastSequence) {
                        lastSequence = record.sequence();
                    }
                    switch (record.type()) {
                        case BEGIN -> {
                            if (!committed.contains(record.stepKey())) {
                                uncommitted.add(record.stepKey());
                            }
                        }
                        case COMMIT -> {
                            uncommitted.remove(record.stepKey());
                            committed.add(record.stepKey());
                            state.put(record.stepKey(), record.payloadJson());
                        }
                        case ABORT -> uncommitted.remove(record.stepKey());
                        case SNAPSHOT -> {
                            // Marker frame anchored after atomic snapshot.json replacement.
                        }
                    }
                    pos += (long) HEADER_BYTES + payloadLen;
                }

                if (truncatedTail && mode == RecoveryMode.REPAIR) {
                    ch.truncate(pos);
                    ch.force(true);
                    repaired = true;
                }
            }
        }

        WalRecoveryReport report = new WalRecoveryReport(
                lastSequence,
                recordsReplayed,
                tornTailBytes,
                truncatedTail,
                crcMismatches,
                repaired,
                committed,
                uncommitted,
                state
        );
        return new LoadedState(lastSequence, committed, uncommitted, state, report);
    }

    private static WalRecord parseRecord(String line) {
        Map<String, Object> obj = JsonMini.parseObject(line);
        long seq = JsonMini.requireLong(obj, "seq");
        long ts = JsonMini.requireLong(obj, "ts");
        WalRecordType type = WalRecordType.valueOf(JsonMini.requireString(obj, "type"));
        String stepKey = JsonMini.requireString(obj, "stepKey");
        String payload = JsonMini.requireString(obj, "payload");
        return new WalRecord(seq, ts, type, stepKey, payload);
    }

    private static int toClampedInt(long value) {
        if (value > Integer.MAX_VALUE) {
            return Integer.MAX_VALUE;
        }
        return (int) Math.max(0L, value);
    }

    private record OpenOptionPair(boolean writable) {
        FileChannel open(Path path) throws IOException {
            if (writable) {
                return FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
            }
            return FileChannel.open(path, StandardOpenOption.READ);
        }
    }

    private record LoadedState(
            long lastSequence,
            Set<String> committed,
            Set<String> uncommitted,
            Map<String, String> state,
            WalRecoveryReport report
    ) {
    }

    public record IdempotentResult(boolean skippedAlreadyCommitted, String payloadJson, long sequence) {
    }

    public record CompactionResult(
            long snapshotSequence,
            int committedCount,
            long walBytesBefore,
            long walBytesAfter,
            long snapshotBytes
    ) {
    }
}
