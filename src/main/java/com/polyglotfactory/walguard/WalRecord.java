package com.polyglotfactory.walguard;

/**
 * Single immutable frame stored inside {@link WalStore}.
 */
public record WalRecord(
        long sequence,
        long timestampMs,
        WalRecordType type,
        String stepKey,
        String payloadJson
) {
    public WalRecord {
        if (sequence < 0) {
            throw new IllegalArgumentException("sequence must be >= 0");
        }
        if (timestampMs < 0) {
            throw new IllegalArgumentException("timestampMs must be >= 0");
        }
        if (type == null) {
            throw new IllegalArgumentException("type must not be null");
        }
        if (type != WalRecordType.SNAPSHOT && (stepKey == null || stepKey.isBlank())) {
            throw new IllegalArgumentException("stepKey must be non-blank for " + type);
        }
        if (stepKey == null) {
            stepKey = "";
        }
        if (payloadJson == null) {
            payloadJson = "";
        }
    }

    public String toPayloadJsonLine() {
        return "{"
                + "\"seq\":" + sequence
                + ",\"ts\":" + timestampMs
                + ",\"type\":" + JsonMini.quote(type.name())
                + ",\"stepKey\":" + JsonMini.quote(stepKey)
                + ",\"payload\":" + JsonMini.quote(payloadJson)
                + "}";
    }
}
