package com.polyglotfactory.walguard;

/**
 * Record types written to the append-only WAL checkpoint log.
 */
public enum WalRecordType {
    BEGIN,
    COMMIT,
    ABORT,
    SNAPSHOT
}
