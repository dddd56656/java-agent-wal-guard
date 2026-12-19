package com.polyglotfactory.walguard;

/**
 * Thresholds and state-machine parameters for {@link WriteAmplificationMonitor}.
 */
public record BreakerConfig(
        double maxAmplificationRatio,
        long minBytesBeforeTrip,
        long maxBytesPerSecond,
        int maxRewriteBursts,
        int windowSeconds,
        long cooldownMs,
        int halfOpenSuccesses
) {
    public BreakerConfig {
        if (!Double.isFinite(maxAmplificationRatio) || maxAmplificationRatio < 1.0) {
            throw new IllegalArgumentException("maxAmplificationRatio must be finite and >= 1.0");
        }
        if (minBytesBeforeTrip < 0) {
            throw new IllegalArgumentException("minBytesBeforeTrip must be >= 0");
        }
        if (maxBytesPerSecond <= 0) {
            throw new IllegalArgumentException("maxBytesPerSecond must be > 0");
        }
        if (maxRewriteBursts <= 0) {
            throw new IllegalArgumentException("maxRewriteBursts must be > 0");
        }
        if (windowSeconds <= 0) {
            throw new IllegalArgumentException("windowSeconds must be > 0");
        }
        if (cooldownMs < 0) {
            throw new IllegalArgumentException("cooldownMs must be >= 0");
        }
        if (halfOpenSuccesses <= 0) {
            throw new IllegalArgumentException("halfOpenSuccesses must be > 0");
        }
    }

    /**
     * Conservative default guard thresholds:
     * trips above 20x cumulative write amplification, > 50 MiB/s rolling write rate,
     * or >= 5 full-file rewrite bursts within a 60-second window (after >= 64 KiB observed).
     */
    public static BreakerConfig defaults() {
        return new BreakerConfig(
                20.0,
                64L * 1024L,
                50L * 1024L * 1024L,
                5,
                60,
                30_000L,
                2
        );
    }
}
