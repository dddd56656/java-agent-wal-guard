package com.polyglotfactory.walguard;

/**
 * Observed write event against a background agent log or state file.
 */
public record WriteSample(
        long timestampMs,
        long bytesWritten,
        long logicalSizeBytes,
        boolean fullRewrite,
        String source
) {
    public WriteSample {
        if (timestampMs < 0) {
            throw new IllegalArgumentException("timestampMs must be >= 0");
        }
        if (bytesWritten < 0) {
            throw new IllegalArgumentException("bytesWritten must be >= 0");
        }
        if (logicalSizeBytes < 0) {
            throw new IllegalArgumentException("logicalSizeBytes must be >= 0");
        }
        if (source == null || source.isBlank()) {
            throw new IllegalArgumentException("source must be non-blank");
        }
    }
}
