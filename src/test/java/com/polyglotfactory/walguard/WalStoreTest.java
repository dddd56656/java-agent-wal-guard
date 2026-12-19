package com.polyglotfactory.walguard;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WalStoreTest {

    @Test
    void persistsAndReplaysIdempotentStepsAcrossRestart(@TempDir Path tempDir) throws Exception {
        AtomicInteger runs = new AtomicInteger(0);
        try (WalStore store = WalStore.open(tempDir)) {
            WalStore.IdempotentResult r1 = store.runIdempotent("fetch-1", () -> {
                runs.incrementAndGet();
                return "{\"rows\":42}";
            });
            assertFalse(r1.skippedAlreadyCommitted());
            assertEquals("{\"rows\":42}", r1.payloadJson());

            store.begin("in-flight", "{\"part\":1}");
            assertTrue(store.uncommittedStepKeys().contains("in-flight"));

            store.abort("failed-step", "{\"reason\":\"timeout\"}");
            assertFalse(store.uncommittedStepKeys().contains("failed-step"));
            assertFalse(store.isCommitted("failed-step"));
        }

        try (WalStore reopened = WalStore.open(tempDir)) {
            WalRecoveryReport report = reopened.recoveryReport();
            assertEquals(Set.of("fetch-1"), report.committedStepKeys());
            assertEquals(Set.of("in-flight"), report.uncommittedStepKeys());
            assertEquals(0, report.tornTailBytesDiscarded());

            WalStore.IdempotentResult replay = reopened.runIdempotent("fetch-1", () -> {
                runs.incrementAndGet();
                return "{\"rows\":999}";
            });
            assertTrue(replay.skippedAlreadyCommitted());
            assertEquals("{\"rows\":42}", replay.payloadJson());
            assertEquals(1, runs.get());
        }
    }

    @Test
    void recoversFromTornTailWithoutLosingCommittedRecords(@TempDir Path tempDir) throws Exception {
        long sizeAfterValidWrites;
        try (WalStore store = WalStore.open(tempDir)) {
            store.commit("step-1", "{\"ok\":true}");
            store.commit("step-2", "{\"msg\":\"中文测试\"}");
            sizeAfterValidWrites = store.walFileSizeBytes();
        }

        Path walFile = tempDir.resolve(WalStore.WAL_FILE_NAME);
        // Append 3-byte truncated header.
        Files.write(walFile, new byte[]{0x57, 0x41, 0x4C}, StandardOpenOption.APPEND);

        // INSPECT must not mutate file.
        try (WalStore inspected = WalStore.open(tempDir, WalStore.RecoveryMode.INSPECT, true)) {
            WalRecoveryReport r = inspected.recoveryReport();
            assertTrue(r.truncatedTornTail());
            assertFalse(r.repaired());
            assertEquals(3, r.tornTailBytesDiscarded());
            assertEquals(sizeAfterValidWrites + 3, Files.size(walFile));
            assertThrows(IllegalStateException.class, () -> inspected.commit("step-3", "{}"));
        }

        // STRICT must throw without repairing.
        assertThrows(IllegalStateException.class,
                () -> WalStore.open(tempDir, WalStore.RecoveryMode.STRICT, true));

        // REPAIR truncates back to exact valid frame boundary.
        try (WalStore repaired = WalStore.open(tempDir, WalStore.RecoveryMode.REPAIR, true)) {
            WalRecoveryReport r = repaired.recoveryReport();
            assertTrue(r.truncatedTornTail());
            assertTrue(r.repaired());
            assertEquals(3, r.tornTailBytesDiscarded());
            assertEquals(Set.of("step-1", "step-2"), r.committedStepKeys());
            assertEquals("{\"msg\":\"中文测试\"}", repaired.getCommittedPayload("step-2"));
            assertEquals(sizeAfterValidWrites, Files.size(walFile));
            repaired.commit("step-3", "{\"after\":true}");
        }
    }

    @Test
    void detectsBitFlipCrcMismatch(@TempDir Path tempDir) throws Exception {
        long firstFrameEnd;
        try (WalStore store = WalStore.open(tempDir)) {
            store.commit("s1", "{\"a\":1}");
            firstFrameEnd = store.walFileSizeBytes();
            store.commit("s2", "{\"b\":2}");
        }

        Path walFile = tempDir.resolve(WalStore.WAL_FILE_NAME);
        byte[] all = Files.readAllBytes(walFile);
        // Flip one bit in the last byte of the second frame payload.
        all[all.length - 2] ^= 0x01;
        Files.write(walFile, all);

        assertThrows(IllegalStateException.class,
                () -> WalStore.open(tempDir, WalStore.RecoveryMode.STRICT, true));

        try (WalStore repaired = WalStore.open(tempDir, WalStore.RecoveryMode.REPAIR, true)) {
            WalRecoveryReport r = repaired.recoveryReport();
            assertEquals(1, r.crcMismatches());
            assertTrue(r.truncatedTornTail());
            assertTrue(r.repaired());
            assertEquals(Set.of("s1"), r.committedStepKeys());
            assertEquals(firstFrameEnd, Files.size(walFile));
        }
    }

    @Test
    void compactsAtomicallyAndPreservesIdempotencyAndSequence(@TempDir Path tempDir) throws Exception {
        long seqBefore;
        try (WalStore store = WalStore.open(tempDir)) {
            for (int i = 1; i <= 15; i++) {
                String val = "{\"n\":" + i + ",\"pad\":\"" + "p".repeat(120) + "\"}";
                store.runIdempotent("job-" + i, () -> val);
            }
            seqBefore = store.currentSequence();
            WalStore.CompactionResult result = store.compactSnapshot();
            assertEquals(seqBefore + 1, result.snapshotSequence());
            assertEquals(15, result.committedCount());
            assertTrue(result.walBytesAfter() < result.walBytesBefore());
            assertTrue(Files.exists(store.snapshotPath()));
        }

        try (WalStore reopened = WalStore.open(tempDir)) {
            assertEquals(seqBefore + 1, reopened.currentSequence());
            assertEquals(15, reopened.committedStepKeys().size());
            AtomicInteger executed = new AtomicInteger(0);
            WalStore.IdempotentResult skip = reopened.runIdempotent("job-7", () -> {
                executed.incrementAndGet();
                return "{}";
            });
            assertTrue(skip.skippedAlreadyCommitted());
            assertEquals(0, executed.get());
            WalRecord next = reopened.commit("job-16", "{\"n\":16}");
            assertEquals(seqBefore + 2, next.sequence());
        }
    }

    @Test
    void validatesStepKeyAndHandlesActionFailureByAborting(@TempDir Path tempDir) throws Exception {
        try (WalStore store = WalStore.open(tempDir)) {
            assertThrows(IllegalArgumentException.class, () -> store.commit("  ", "{}"));
            assertThrows(RuntimeException.class, () -> store.runIdempotent("boom", () -> {
                throw new RuntimeException("simulated crash");
            }));
            assertFalse(store.isCommitted("boom"));
            assertFalse(store.uncommittedStepKeys().contains("boom"));
        }
    }
}
