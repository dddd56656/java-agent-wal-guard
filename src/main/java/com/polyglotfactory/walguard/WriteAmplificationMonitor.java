package com.polyglotfactory.walguard;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Monitors cumulative write amplification, rolling write throughput, and rewrite bursts
 * for background agent logs, driving a CLOSED / OPEN / HALF_OPEN circuit breaker.
 */
public final class WriteAmplificationMonitor {

    private final BreakerConfig config;
    private final Deque<WriteSample> window = new ArrayDeque<>();
    private final Map<String, FileObservation> fileObservations = new HashMap<>();

    private BreakerState state = BreakerState.CLOSED;
    private long openedAtMs = -1L;
    private int consecutiveHalfOpenHealthy = 0;
    private long lastTimestampMs = -1L;
    private long cumulativeBytesWritten = 0L;
    private long latestLogicalBytes = 0L;

    public WriteAmplificationMonitor(BreakerConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        this.config = config;
    }

    public BreakerState state() {
        return state;
    }

    public long cumulativeBytesWritten() {
        return cumulativeBytesWritten;
    }

    public long latestLogicalBytes() {
        return latestLogicalBytes;
    }

    /**
     * Records a single write sample and evaluates circuit-breaker transitions.
     */
    public BreakerVerdict record(WriteSample sample) {
        if (sample == null) {
            throw new IllegalArgumentException("sample must not be null");
        }
        if (lastTimestampMs >= 0 && sample.timestampMs() < lastTimestampMs) {
            throw new IllegalArgumentException(
                    "timestampMs must be non-decreasing: got " + sample.timestampMs()
                            + " < " + lastTimestampMs);
        }
        lastTimestampMs = sample.timestampMs();

        BreakerState previous = state;
        if (state == BreakerState.OPEN && openedAtMs >= 0
                && sample.timestampMs() - openedAtMs >= config.cooldownMs()) {
            state = BreakerState.HALF_OPEN;
            consecutiveHalfOpenHealthy = 0;
        }

        cumulativeBytesWritten = Math.addExact(cumulativeBytesWritten, sample.bytesWritten());
        latestLogicalBytes = sample.logicalSizeBytes();
        window.addLast(sample);
        pruneWindow(sample.timestampMs());

        long windowBytes = 0L;
        int rewriteEvents = 0;
        for (WriteSample s : window) {
            windowBytes = Math.addExact(windowBytes, s.bytesWritten());
            if (s.fullRewrite()) {
                rewriteEvents++;
            }
        }

        double spanSeconds = computeWindowSpanSeconds(sample.timestampMs());
        double bytesPerSecond = windowBytes / spanSeconds;
        double waRatio = computeAmplificationRatio(cumulativeBytesWritten, latestLogicalBytes);

        List<String> reasons = evaluateReasons(waRatio, bytesPerSecond, rewriteEvents);
        boolean breached = !reasons.isEmpty();

        if (state == BreakerState.CLOSED) {
            if (breached) {
                state = BreakerState.OPEN;
                openedAtMs = sample.timestampMs();
                consecutiveHalfOpenHealthy = 0;
            }
        } else if (state == BreakerState.HALF_OPEN) {
            if (breached) {
                state = BreakerState.OPEN;
                openedAtMs = sample.timestampMs();
                consecutiveHalfOpenHealthy = 0;
            } else {
                consecutiveHalfOpenHealthy++;
                if (consecutiveHalfOpenHealthy >= config.halfOpenSuccesses()) {
                    state = BreakerState.CLOSED;
                    openedAtMs = -1L;
                    consecutiveHalfOpenHealthy = 0;
                }
            }
        } else if (state == BreakerState.OPEN && breached) {
            openedAtMs = sample.timestampMs();
        }

        boolean tripped = state == BreakerState.OPEN;
        String action = switch (state) {
            case CLOSED -> "CONTINUE";
            case HALF_OPEN -> "PROBE_LIMITED_WRITE";
            case OPEN -> "DRY_RUN_THROTTLE_AND_CHECKPOINT";
        };

        return new BreakerVerdict(
                state,
                previous,
                tripped,
                waRatio,
                bytesPerSecond,
                cumulativeBytesWritten,
                latestLogicalBytes,
                rewriteEvents,
                reasons,
                action
        );
    }

    /**
     * Observes a real file on disk, inferring estimated bytes written and full-rewrite churn
     * from size deltas and last-modified timestamps between polls.
     */
    public BreakerVerdict observeFileSnapshot(Path path, long timestampMs) throws IOException {
        if (path == null) {
            throw new IllegalArgumentException("path must not be null");
        }
        Path normalized = path.toAbsolutePath().normalize();
        long currentSize = Files.size(normalized);
        FileTime modified = Files.getLastModifiedTime(normalized);
        String key = normalized.toString();

        FileObservation prev = fileObservations.get(key);
        long bytesWritten;
        boolean fullRewrite = false;
        if (prev == null) {
            bytesWritten = currentSize;
        } else if (currentSize < prev.sizeBytes()) {
            // File shrank: treat as truncate + rewrite.
            bytesWritten = currentSize;
            fullRewrite = true;
        } else if (currentSize == prev.sizeBytes() && !modified.equals(prev.modifiedTime())) {
            // Modified in place without size change: conservative estimate equals full file size.
            bytesWritten = currentSize;
            fullRewrite = currentSize > 0;
        } else {
            bytesWritten = currentSize - prev.sizeBytes();
        }

        fileObservations.put(key, new FileObservation(currentSize, modified));
        return record(new WriteSample(timestampMs, bytesWritten, currentSize, fullRewrite, key));
    }

    private void pruneWindow(long nowMs) {
        long windowMs = config.windowSeconds() * 1000L;
        while (!window.isEmpty() && nowMs - window.peekFirst().timestampMs() > windowMs) {
            window.removeFirst();
        }
    }

    private double computeWindowSpanSeconds(long nowMs) {
        if (window.size() <= 1) {
            return 1.0;
        }
        long oldest = window.peekFirst().timestampMs();
        long elapsedMs = Math.max(1000L, nowMs - oldest);
        return elapsedMs / 1000.0;
    }

    private static double computeAmplificationRatio(long cumulativeBytes, long logicalBytes) {
        if (cumulativeBytes == 0L) {
            return 0.0;
        }
        long denominator = Math.max(1L, logicalBytes);
        return (double) cumulativeBytes / (double) denominator;
    }

    private List<String> evaluateReasons(double waRatio, double bytesPerSecond, int rewriteEvents) {
        List<String> reasons = new ArrayList<>();
        if (cumulativeBytesWritten < config.minBytesBeforeTrip()) {
            return reasons;
        }
        if (waRatio > config.maxAmplificationRatio()) {
            reasons.add("amplification_ratio_exceeded:" + JsonMini.formatDouble(waRatio)
                    + ">" + JsonMini.formatDouble(config.maxAmplificationRatio()));
        }
        if (bytesPerSecond > config.maxBytesPerSecond()) {
            reasons.add("write_rate_exceeded:" + JsonMini.formatDouble(bytesPerSecond)
                    + ">" + config.maxBytesPerSecond());
        }
        if (rewriteEvents >= config.maxRewriteBursts()) {
            reasons.add("rewrite_burst_exceeded:" + rewriteEvents
                    + ">=" + config.maxRewriteBursts());
        }
        return reasons;
    }

    private record FileObservation(long sizeBytes, FileTime modifiedTime) {
    }
}
