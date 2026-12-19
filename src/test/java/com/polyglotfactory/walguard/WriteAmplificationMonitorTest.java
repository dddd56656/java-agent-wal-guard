package com.polyglotfactory.walguard;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WriteAmplificationMonitorTest {

    @Test
    void appendOnlyGrowthStaysClosed() {
        WriteAmplificationMonitor monitor = new WriteAmplificationMonitor(BreakerConfig.defaults());
        BreakerVerdict last = null;
        for (int i = 1; i <= 10; i++) {
            last = monitor.record(new WriteSample(i * 1000L, 16_384L, i * 16_384L, false, "agent.log"));
            assertFalse(last.tripped());
            assertEquals(BreakerState.CLOSED, last.state());
        }
        assertEquals(1.0, last.amplificationRatio(), 0.0001);
        assertEquals("CONTINUE", last.recommendedAction());
    }

    @Test
    void tripsOnAmplificationRatioAndRecoversAfterCooldown() {
        BreakerConfig config = new BreakerConfig(4.0, 10_000L, 100_000_000L, 50, 60, 10_000L, 2);
        WriteAmplificationMonitor monitor = new WriteAmplificationMonitor(config);

        BreakerVerdict first = monitor.record(new WriteSample(1_000L, 5_000L, 5_000L, false, "state.json"));
        assertFalse(first.tripped());

        // Rewrite 5KB file 5 more times -> cumulative 30KB / logical 5KB = 6.0x > 4.0x
        BreakerVerdict tripped = null;
        for (int i = 2; i <= 6; i++) {
            tripped = monitor.record(new WriteSample(i * 1_000L, 5_000L, 5_000L, true, "state.json"));
        }
        assertTrue(tripped.tripped());
        assertEquals(BreakerState.OPEN, tripped.state());
        assertTrue(tripped.reasons().stream().anyMatch(r -> r.startsWith("amplification_ratio_exceeded:")));
        assertEquals("DRY_RUN_THROTTLE_AND_CHECKPOINT", tripped.recommendedAction());

        // After cooldown elapses with a healthy larger logical file (waRatio <= 4.0), enters HALF_OPEN.
        BreakerVerdict probe1 = monitor.record(new WriteSample(20_000L, 1_000L, 10_000L, false, "state.json"));
        assertEquals(BreakerState.HALF_OPEN, probe1.state());
        assertFalse(probe1.tripped());
        assertEquals("PROBE_LIMITED_WRITE", probe1.recommendedAction());

        BreakerVerdict probe2 = monitor.record(new WriteSample(21_000L, 1_000L, 10_000L, false, "state.json"));
        assertEquals(BreakerState.CLOSED, probe2.state());
        assertFalse(probe2.tripped());
    }

    @Test
    void halfOpenRelapsesToOpenOnBreach() {
        BreakerConfig config = new BreakerConfig(3.0, 100L, 50_000_000L, 50, 60, 5_000L, 2);
        WriteAmplificationMonitor monitor = new WriteAmplificationMonitor(config);

        BreakerVerdict open = monitor.record(new WriteSample(1_000L, 1_000L, 100L, true, "log"));
        assertEquals(BreakerState.OPEN, open.state());

        // Enter HALF_OPEN with one healthy probe after cooldown.
        BreakerVerdict halfOpen = monitor.record(new WriteSample(10_000L, 100L, 1_000L, false, "log"));
        assertEquals(BreakerState.HALF_OPEN, halfOpen.state());
        assertEquals(BreakerState.OPEN, halfOpen.previousState());

        // Second probe breaches amplification ratio -> relapses HALF_OPEN -> OPEN.
        BreakerVerdict relapse = monitor.record(new WriteSample(11_000L, 2_500L, 100L, true, "log"));
        assertEquals(BreakerState.OPEN, relapse.state());
        assertEquals(BreakerState.HALF_OPEN, relapse.previousState());
        assertTrue(relapse.tripped());
    }

    @Test
    void tripsOnRewriteBurstsAndWriteRate() {
        BreakerConfig config = new BreakerConfig(100.0, 100L, 1_000L, 3, 60, 5_000L, 1);
        WriteAmplificationMonitor monitor = new WriteAmplificationMonitor(config);

        monitor.record(new WriteSample(1_000L, 500L, 500L, true, "log"));
        monitor.record(new WriteSample(2_000L, 500L, 500L, true, "log"));
        BreakerVerdict tripped = monitor.record(new WriteSample(3_000L, 1_500L, 1_500L, true, "log"));
        assertTrue(tripped.tripped());
        assertEquals(3, tripped.rewriteEventsInWindow());
        assertTrue(tripped.reasons().stream().anyMatch(r -> r.startsWith("write_rate_exceeded:")));
        assertTrue(tripped.reasons().stream().anyMatch(r -> r.startsWith("rewrite_burst_exceeded:")));
    }

    @Test
    void rejectsOutOfOrderTimestampsAndInvalidConfig() {
        WriteAmplificationMonitor monitor = new WriteAmplificationMonitor(BreakerConfig.defaults());
        monitor.record(new WriteSample(5_000L, 10L, 10L, false, "log"));
        assertThrows(IllegalArgumentException.class,
                () -> monitor.record(new WriteSample(4_999L, 10L, 10L, false, "log")));
        assertThrows(IllegalArgumentException.class,
                () -> new BreakerConfig(0.5, 0L, 100L, 1, 1, 0L, 1));
        assertThrows(IllegalArgumentException.class,
                () -> new WriteSample(-1L, 0L, 0L, false, "log"));
        assertThrows(IllegalArgumentException.class,
                () -> new WriteSample(1L, 0L, 0L, false, " "));
    }

    @Test
    void handlesZeroLogicalSizeEdgeCase() {
        WriteAmplificationMonitor monitor = new WriteAmplificationMonitor(BreakerConfig.defaults());
        BreakerVerdict zero = monitor.record(new WriteSample(1_000L, 0L, 0L, false, "empty.log"));
        assertEquals(0.0, zero.amplificationRatio(), 0.0001);

        BreakerVerdict churnToZero = monitor.record(new WriteSample(2_000L, 50L, 0L, true, "empty.log"));
        assertEquals(50.0, churnToZero.amplificationRatio(), 0.0001);
    }

    @Test
    void observesRealFileAppendAndTruncateRewrite(@TempDir Path tempDir) throws Exception {
        Path target = tempDir.resolve("task.log");
        Files.writeString(target, "0123456789", StandardCharsets.UTF_8);
        Files.setLastModifiedTime(target, FileTime.from(Instant.ofEpochSecond(100)));

        WriteAmplificationMonitor monitor = new WriteAmplificationMonitor(BreakerConfig.defaults());
        BreakerVerdict v1 = monitor.observeFileSnapshot(target, 1_000L);
        assertEquals(10L, v1.cumulativeBytesWritten());
        assertEquals(0, v1.rewriteEventsInWindow());

        // Append 5 bytes.
        Files.writeString(target, "0123456789abcde", StandardCharsets.UTF_8);
        Files.setLastModifiedTime(target, FileTime.from(Instant.ofEpochSecond(101)));
        BreakerVerdict v2 = monitor.observeFileSnapshot(target, 2_000L);
        assertEquals(15L, v2.cumulativeBytesWritten());
        assertEquals(0, v2.rewriteEventsInWindow());

        // Truncate/rewrite smaller.
        Files.writeString(target, "abcd", StandardCharsets.UTF_8);
        Files.setLastModifiedTime(target, FileTime.from(Instant.ofEpochSecond(102)));
        BreakerVerdict v3 = monitor.observeFileSnapshot(target, 3_000L);
        assertEquals(19L, v3.cumulativeBytesWritten());
        assertEquals(1, v3.rewriteEventsInWindow());

        // In-place overwrite same size with newer mtime.
        Files.writeString(target, "wxyz", StandardCharsets.UTF_8);
        Files.setLastModifiedTime(target, FileTime.from(Instant.ofEpochSecond(103)));
        BreakerVerdict v4 = monitor.observeFileSnapshot(target, 4_000L);
        assertEquals(23L, v4.cumulativeBytesWritten());
        assertEquals(2, v4.rewriteEventsInWindow());
    }
}
