package com.polyglotfactory.walguard;

import java.util.Map;
import java.util.Set;

/**
 * Structured recovery summary emitted when opening or inspecting a {@link WalStore}.
 */
public record WalRecoveryReport(
        long lastSequence,
        long recordsReplayed,
        int tornTailBytesDiscarded,
        boolean truncatedTornTail,
        int crcMismatches,
        boolean repaired,
        Set<String> committedStepKeys,
        Set<String> uncommittedStepKeys,
        Map<String, String> stateSnapshot
) {
    public WalRecoveryReport {
        committedStepKeys = Set.copyOf(committedStepKeys);
        uncommittedStepKeys = Set.copyOf(uncommittedStepKeys);
        stateSnapshot = Map.copyOf(stateSnapshot);
    }

    public String toJson() {
        return "{"
                + "\"lastSequence\":" + lastSequence
                + ",\"recordsReplayed\":" + recordsReplayed
                + ",\"tornTailBytesDiscarded\":" + tornTailBytesDiscarded
                + ",\"truncatedTornTail\":" + truncatedTornTail
                + ",\"crcMismatches\":" + crcMismatches
                + ",\"repaired\":" + repaired
                + ",\"committedCount\":" + committedStepKeys.size()
                + ",\"uncommittedCount\":" + uncommittedStepKeys.size()
                + ",\"committedStepKeys\":" + formatSet(committedStepKeys)
                + ",\"uncommittedStepKeys\":" + formatSet(uncommittedStepKeys)
                + "}";
    }

    private static String formatSet(Set<String> values) {
        StringBuilder sb = new StringBuilder("[");
        boolean first = true;
        for (String v : values.stream().sorted().toList()) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            sb.append(JsonMini.quote(v));
        }
        sb.append(']');
        return sb.toString();
    }
}
