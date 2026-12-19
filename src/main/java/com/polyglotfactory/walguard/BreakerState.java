package com.polyglotfactory.walguard;

/**
 * Circuit-breaker state for background agent write-amplification guarding.
 */
public enum BreakerState {
    CLOSED,
    OPEN,
    HALF_OPEN
}
