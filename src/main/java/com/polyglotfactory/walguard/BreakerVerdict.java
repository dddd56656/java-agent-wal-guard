package com.polyglotfactory.walguard;

import java.util.List;

/**
 * Immutable evaluation result produced by {@link WriteAmplificationMonitor}.
 */
public record BreakerVerdict(
        BreakerState state,
        BreakerState previousState,
        boolean tripped,
        double amplificationRatio,
        double bytesPerSecond,
        long cumulativeBytesWritten,
        long finalLogicalBytes,
        int rewriteEventsInWindow,
        List<String> reasons,
        String recommendedAction
) {
    public BreakerVerdict {
        reasons = List.copyOf(reasons);
    }

    public String toJson() {
        StringBuilder reasonsJson = new StringBuilder("[");
        for (int i = 0; i < reasons.size(); i++) {
            if (i > 0) {
                reasonsJson.append(',');
            }
            reasonsJson.append(JsonMini.quote(reasons.get(i)));
        }
        reasonsJson.append(']');

        return "{"
                + "\"state\":" + JsonMini.quote(state.name())
                + ",\"previousState\":" + JsonMini.quote(previousState.name())
                + ",\"tripped\":" + tripped
                + ",\"amplificationRatio\":" + JsonMini.formatDouble(amplificationRatio)
                + ",\"bytesPerSecond\":" + JsonMini.formatDouble(bytesPerSecond)
                + ",\"cumulativeBytesWritten\":" + cumulativeBytesWritten
                + ",\"finalLogicalBytes\":" + finalLogicalBytes
                + ",\"rewriteEventsInWindow\":" + rewriteEventsInWindow
                + ",\"reasons\":" + reasonsJson
                + ",\"recommendedAction\":" + JsonMini.quote(recommendedAction)
                + "}";
    }
}
