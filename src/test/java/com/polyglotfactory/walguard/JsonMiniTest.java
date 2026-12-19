package com.polyglotfactory.walguard;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JsonMiniTest {

    @Test
    void roundTripsSpecialCharsAndUnicode() {
        String original = "line1\n\"quoted\"\t\\slash\u0007中文";
        String json = "{\"msg\":" + JsonMini.quote(original) + ",\"count\":7,\"ok\":true}";
        Map<String, Object> parsed = JsonMini.parseObject(json);
        assertEquals(original, JsonMini.requireString(parsed, "msg"));
        assertEquals(7L, JsonMini.requireLong(parsed, "count"));
        assertTrue(JsonMini.optionalBoolean(parsed, "ok", false));
    }

    @Test
    void rejectsMalformedJsonAndDuplicateKeys() {
        assertThrows(IllegalArgumentException.class, () -> JsonMini.parseObject("not-json"));
        assertThrows(IllegalArgumentException.class, () -> JsonMini.parseObject("{\"a\":1} extra"));
        assertThrows(IllegalArgumentException.class, () -> JsonMini.parseObject("{\"a\":1,\"a\":2}"));
        assertThrows(IllegalArgumentException.class, () -> JsonMini.parseObject("{\"a\":\"unterminated}"));
        assertThrows(IllegalArgumentException.class, () -> JsonMini.parseObject("{\"a\":}"));
    }
}
