package com.sluice.proxy.config;

import com.sluice.proxy.testing.T;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public final class JsonTests {

    private JsonTests() {
    }

    public static void register() {
        T.test("json: scalars, arrays and objects parse to the expected Java types", JsonTests::scalars);
        T.test("json: all string escapes and surrogate pairs decode", JsonTests::escapes);
        T.test("json: integers keep full 64-bit precision", JsonTests::longPrecision);
        T.test("json: strict grammar rejections", JsonTests::rejections);
        T.test("json: nesting of 32 is accepted and 33 is rejected", JsonTests::depth);
        T.test("json: writer output parses back to the same value", JsonTests::roundTrip);
        T.test("json: writer refuses NaN, infinity and lone surrogates", JsonTests::writerRefusals);
    }

    private static void scalars() throws Exception {
        T.eq(Boolean.TRUE, Json.parse(" true "), "true");
        T.eq(Boolean.FALSE, Json.parse("false"), "false");
        T.check(Json.parse("null") == null, "null");
        T.eq(-0L, Json.parse("-0"), "-0 is the integer 0");
        T.eq(1.5, Json.parse("1.5"), "fraction is a Double");
        T.eq(100.0, Json.parse("1e2"), "exponent is a Double");
        T.eq(0.25, Json.parse("2.5E-1"), "signed exponent");
        T.eq(List.of(1L, "a", Boolean.TRUE), Json.parse("[1, \"a\", true]"), "array");
        Object o = Json.parse("{\"b\":1,\"a\":[]}");
        T.check(o instanceof Map<?, ?> m && m.keySet().toString().equals("[b, a]"), "object keeps key order");
        T.eq(List.of(), Json.parse("[ ]"), "empty array");
        T.eq(Map.of(), Json.parse("{\n}"), "empty object with whitespace");
    }

    private static void escapes() throws Exception {
        T.eq("\"\\/\b\f\n\r\t", Json.parse("\"\\\"\\\\\\/\\b\\f\\n\\r\\t\""), "simple escapes");
        T.eq("A\u00e9\u20ac", Json.parse("\"\\u0041\\u00E9\\u20ac\""), "unicode escapes, both hex cases");
        T.eq("\uD83D\uDE00", Json.parse("\"\\uD83D\\uDE00\""), "escaped surrogate pair");
        T.eq("\uD83D\uDE00", Json.parse("\"\uD83D\uDE00\""), "raw surrogate pair");
        T.eq("\u0000", Json.parse("\"\\u0000\""), "NUL escape");
    }

    private static void longPrecision() throws Exception {
        T.eq(Long.MAX_VALUE, Json.parse("9223372036854775807"), "Long.MAX_VALUE");
        T.eq(Long.MIN_VALUE, Json.parse("-9223372036854775808"), "Long.MIN_VALUE");
        long big = 9_007_199_254_740_993L;
        T.eq(big, Json.parse(Long.toString(big)), "above 2^53 stays exact");
        T.eq(Json.write(Long.MAX_VALUE), Long.toString(Long.MAX_VALUE), "writer keeps precision");
    }

    private static void rejections() {
        String[] bad = {
                "", " ", "01", "-01", "00", "1.", ".5", "-", "1e", "1e+", "+1", "NaN", "Infinity", "-Infinity",
                "[1,]", "[,1]", "{\"a\":1,}", "{,}", "{\"a\" 1}", "{\"a\":1 \"b\":2}",
                "{\"a\":1,\"a\":2}", "1 2", "{} x", "[1]]", "tru", "nul", "fals", "truex",
                "9223372036854775808", "-9223372036854775809", "1e400", "-1e400",
                "\"\\uD800\"", "\"\\uDC00\"", "\"\\uD800x\"", "\"\\uD800\\u0041\"", "\"\\uDC00\\uDC00\"",
                "\"\\x41\"", "\"\\u12\"", "\"\\u12G4\"", "\"abc", "\"a\tb\"", "\"a\nb\"",
                "[", "{", "{1:2}", "\u00a01", "\u000b1", "'a'", "\"\\", "\u0660"
        };
        for (String text : bad) {
            T.throwsA(JsonException.class, () -> Json.parse(text));
        }
        T.check(true, "all " + bad.length + " inputs rejected");
    }

    private static void depth() throws Exception {
        T.check(Json.parse("[".repeat(32) + "]".repeat(32)) instanceof List<?>, "32 nested arrays accepted");
        T.throwsA(JsonException.class, () -> Json.parse("[".repeat(33) + "]".repeat(33)));
        T.throwsA(JsonException.class, () -> Json.parse("{\"a\":".repeat(33) + "1" + "}".repeat(33)));
    }

    private static void roundTrip() throws Exception {
        Map<String, Object> m = new java.util.LinkedHashMap<>();
        m.put("text", "quote\" slash\\ tab\t nl\n ctl\u0001 emoji\uD83D\uDE00 e\u00e9");
        m.put("n", -42L);
        m.put("d", 0.1);
        m.put("big", 1.0E-7);
        m.put("flag", false);
        m.put("nothing", null);
        List<Object> list = new ArrayList<>(List.of(1L, List.of(), Map.of()));
        m.put("list", list);
        String text = Json.write(m);
        T.eq(m, Json.parse(text), "round trip");
        T.eq(text, Json.write(Json.parse(text)), "write is stable");
    }

    private static void writerRefusals() {
        T.throwsA(IllegalArgumentException.class, () -> Json.write(Double.NaN));
        T.throwsA(IllegalArgumentException.class, () -> Json.write(Double.POSITIVE_INFINITY));
        T.throwsA(IllegalArgumentException.class, () -> Json.write("\uD800"));
        T.throwsA(IllegalArgumentException.class, () -> Json.write(new Object()));
    }
}
