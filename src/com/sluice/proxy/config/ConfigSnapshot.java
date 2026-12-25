package com.sluice.proxy.config;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * An immutable runtime configuration with its version. A request reads one snapshot from start to end.
 */
public record ConfigSnapshot(
        long version,
        double bucketCapacity,
        double bucketRefillPerSec,
        int maxClients,
        long leakIntervalMs,
        int weightHigh,
        int weightNormal,
        int weightLow,
        int queueCapacity,
        long cacheTtlMs,
        int cacheMaxEntries,
        long cacheMaxBytes,
        int cacheMaxEntryBytes,
        int connectTimeoutMs,
        int readTimeoutMs,
        int requestTimeoutMs,
        int clientHeadTimeoutMs,
        int healthIntervalMs,
        int healthFailures,
        int healthSuccesses,
        String healthPath,
        boolean trustClientIdHeader,
        List<String> backends) {

    private static final int MAX_BACKENDS = 64;
    private static final int MAX_PATH_LENGTH = 256;
    private static final List<String> FIELDS = List.of(
            "bucketCapacity", "bucketRefillPerSec", "maxClients", "leakIntervalMs",
            "weightHigh", "weightNormal", "weightLow", "queueCapacity",
            "cacheTtlMs", "cacheMaxEntries", "cacheMaxBytes", "cacheMaxEntryBytes",
            "connectTimeoutMs", "readTimeoutMs", "requestTimeoutMs", "clientHeadTimeoutMs",
            "healthIntervalMs", "healthFailures", "healthSuccesses", "healthPath",
            "trustClientIdHeader", "backends");
    private static final Object MISSING = new Object();

    public ConfigSnapshot {
        backends = List.copyOf(backends);
    }

    public static ConfigSnapshot defaults() {
        List<String> hosts = new ArrayList<>();
        for (int port : ProxyConfig.BACKEND_PORTS) {
            hosts.add("127.0.0.1:" + port);
        }
        return new ConfigSnapshot(0,
                ProxyConfig.TOKEN_BUCKET_CAPACITY, ProxyConfig.TOKEN_REFILL_PER_SEC, ProxyConfig.MAX_CLIENTS,
                ProxyConfig.LEAK_INTERVAL_MS,
                ProxyConfig.WFQ_WEIGHT_HIGH, ProxyConfig.WFQ_WEIGHT_NORMAL, ProxyConfig.WFQ_WEIGHT_LOW,
                ProxyConfig.WFQ_QUEUE_CAPACITY,
                ProxyConfig.CACHE_TTL_MS, ProxyConfig.CACHE_MAX_ENTRIES, ProxyConfig.CACHE_MAX_BYTES,
                ProxyConfig.CACHE_MAX_ENTRY_BYTES,
                ProxyConfig.BACKEND_CONNECT_TIMEOUT_MS, ProxyConfig.BACKEND_READ_TIMEOUT_MS,
                ProxyConfig.REQUEST_TIMEOUT_MS, ProxyConfig.CLIENT_HEAD_TIMEOUT_MS,
                ProxyConfig.HEARTBEAT_INTERVAL_MS, ProxyConfig.HEALTH_FAILURES, ProxyConfig.HEALTH_SUCCESSES,
                ProxyConfig.HEALTH_PATH,
                ProxyConfig.TRUST_CLIENT_ID_HEADER,
                hosts);
    }

    /** Parses a config document. Every field is required and unknown fields are rejected. */
    public static ConfigSnapshot fromJson(long version, String json) throws ConfigException {
        Object root;
        try {
            root = Json.parse(json);
        } catch (JsonException e) {
            throw new ConfigException(List.of("invalid JSON: " + e.getMessage()));
        }
        if (!(root instanceof Map<?, ?> map)) {
            throw new ConfigException(List.of("the config must be a JSON object"));
        }
        return fromMap(version, map);
    }

    /** The config fields as JSON text, without the version. */
    public String toJson() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("bucketCapacity", bucketCapacity);
        m.put("bucketRefillPerSec", bucketRefillPerSec);
        m.put("maxClients", (long) maxClients);
        m.put("leakIntervalMs", leakIntervalMs);
        m.put("weightHigh", (long) weightHigh);
        m.put("weightNormal", (long) weightNormal);
        m.put("weightLow", (long) weightLow);
        m.put("queueCapacity", (long) queueCapacity);
        m.put("cacheTtlMs", cacheTtlMs);
        m.put("cacheMaxEntries", (long) cacheMaxEntries);
        m.put("cacheMaxBytes", cacheMaxBytes);
        m.put("cacheMaxEntryBytes", (long) cacheMaxEntryBytes);
        m.put("connectTimeoutMs", (long) connectTimeoutMs);
        m.put("readTimeoutMs", (long) readTimeoutMs);
        m.put("requestTimeoutMs", (long) requestTimeoutMs);
        m.put("clientHeadTimeoutMs", (long) clientHeadTimeoutMs);
        m.put("healthIntervalMs", (long) healthIntervalMs);
        m.put("healthFailures", (long) healthFailures);
        m.put("healthSuccesses", (long) healthSuccesses);
        m.put("healthPath", healthPath);
        m.put("trustClientIdHeader", trustClientIdHeader);
        m.put("backends", new ArrayList<Object>(backends));
        return Json.write(m);
    }

    /** Every problem with these values; empty when the config is usable. */
    public List<String> validate() {
        List<String> p = new ArrayList<>();
        rangeD(p, "bucketCapacity", bucketCapacity, 1, 10_000);
        rangeD(p, "bucketRefillPerSec", bucketRefillPerSec, 0.001, 10_000);
        rangeL(p, "maxClients", maxClients, 1, 10_000);
        rangeL(p, "leakIntervalMs", leakIntervalMs, 1, 60_000);
        rangeL(p, "weightHigh", weightHigh, 1, 100);
        rangeL(p, "weightNormal", weightNormal, 1, 100);
        rangeL(p, "weightLow", weightLow, 1, 100);
        rangeL(p, "queueCapacity", queueCapacity, 1, 10_000);
        rangeL(p, "cacheTtlMs", cacheTtlMs, 0, 86_400_000L);
        rangeL(p, "cacheMaxEntries", cacheMaxEntries, 0, 100_000);
        rangeL(p, "cacheMaxBytes", cacheMaxBytes, 0, 1L << 30);
        rangeL(p, "cacheMaxEntryBytes", cacheMaxEntryBytes, 0, 8L << 20);
        if (cacheMaxEntryBytes > cacheMaxBytes) {
            p.add("cacheMaxEntryBytes must not exceed cacheMaxBytes");
        }
        rangeL(p, "connectTimeoutMs", connectTimeoutMs, 1, 60_000);
        rangeL(p, "readTimeoutMs", readTimeoutMs, 1, 600_000);
        rangeL(p, "requestTimeoutMs", requestTimeoutMs, 1, 600_000);
        rangeL(p, "clientHeadTimeoutMs", clientHeadTimeoutMs, 1, 600_000);
        if (requestTimeoutMs < connectTimeoutMs) {
            p.add("requestTimeoutMs must be at least connectTimeoutMs");
        }
        rangeL(p, "healthIntervalMs", healthIntervalMs, 100, 600_000);
        rangeL(p, "healthFailures", healthFailures, 1, 100);
        rangeL(p, "healthSuccesses", healthSuccesses, 1, 100);
        healthPathProblem(p);
        backendProblems(p);
        return List.copyOf(p);
    }

    static ConfigSnapshot fromMap(long version, Map<?, ?> map) throws ConfigException {
        Reader r = new Reader(map);
        for (Object key : map.keySet()) {
            if (!FIELDS.contains(String.valueOf(key))) {
                r.problems.add("unknown field: " + key);
            }
        }
        double bucketCapacity = r.decimal("bucketCapacity");
        double bucketRefillPerSec = r.decimal("bucketRefillPerSec");
        int maxClients = r.intValue("maxClients");
        long leakIntervalMs = r.integer("leakIntervalMs");
        int weightHigh = r.intValue("weightHigh");
        int weightNormal = r.intValue("weightNormal");
        int weightLow = r.intValue("weightLow");
        int queueCapacity = r.intValue("queueCapacity");
        long cacheTtlMs = r.integer("cacheTtlMs");
        int cacheMaxEntries = r.intValue("cacheMaxEntries");
        long cacheMaxBytes = r.integer("cacheMaxBytes");
        int cacheMaxEntryBytes = r.intValue("cacheMaxEntryBytes");
        int connectTimeoutMs = r.intValue("connectTimeoutMs");
        int readTimeoutMs = r.intValue("readTimeoutMs");
        int requestTimeoutMs = r.intValue("requestTimeoutMs");
        int clientHeadTimeoutMs = r.intValue("clientHeadTimeoutMs");
        int healthIntervalMs = r.intValue("healthIntervalMs");
        int healthFailures = r.intValue("healthFailures");
        int healthSuccesses = r.intValue("healthSuccesses");
        String healthPath = r.text("healthPath");
        boolean trust = r.bool("trustClientIdHeader");
        List<String> backends = r.texts("backends");
        if (!r.problems.isEmpty()) {
            throw new ConfigException(r.problems);
        }
        ConfigSnapshot s = new ConfigSnapshot(version, bucketCapacity, bucketRefillPerSec, maxClients,
                leakIntervalMs, weightHigh, weightNormal, weightLow, queueCapacity,
                cacheTtlMs, cacheMaxEntries, cacheMaxBytes, cacheMaxEntryBytes,
                connectTimeoutMs, readTimeoutMs, requestTimeoutMs, clientHeadTimeoutMs,
                healthIntervalMs, healthFailures, healthSuccesses, healthPath, trust, backends);
        List<String> problems = s.validate();
        if (!problems.isEmpty()) {
            throw new ConfigException(problems);
        }
        return s;
    }

    private static void rangeL(List<String> p, String name, long v, long min, long max) {
        if (v < min || v > max) {
            p.add(name + " must be between " + min + " and " + max + ", was " + v);
        }
    }

    private static void rangeD(List<String> p, String name, double v, double min, double max) {
        if (!(v >= min && v <= max)) {
            p.add(name + " must be between " + min + " and " + max + ", was " + v);
        }
    }

    private void healthPathProblem(List<String> p) {
        if (healthPath == null) {
            p.add("healthPath is required");
            return;
        }
        if (healthPath.isEmpty() || healthPath.charAt(0) != '/') {
            p.add("healthPath must start with /");
        } else if (healthPath.length() > MAX_PATH_LENGTH) {
            p.add("healthPath must be at most " + MAX_PATH_LENGTH + " characters");
        }
        for (int i = 0; healthPath != null && i < healthPath.length(); i++) {
            char c = healthPath.charAt(i);
            if (c <= 0x20 || c == 0x7f) {
                p.add("healthPath must not contain spaces or control characters");
                break;
            }
        }
    }

    private void backendProblems(List<String> p) {
        if (backends.isEmpty() || backends.size() > MAX_BACKENDS) {
            p.add("backends must hold 1 to " + MAX_BACKENDS + " entries, found " + backends.size());
        }
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < backends.size(); i++) {
            String b = backends.get(i);
            String problem = backendProblem(b);
            if (problem != null) {
                p.add("backends[" + i + "] " + problem);
            } else if (!seen.add(b)) {
                p.add("backends[" + i + "] is listed twice: " + b);
            }
        }
    }

    private static String backendProblem(String b) {
        int colon = b.lastIndexOf(':');
        if (colon <= 0 || colon == b.length() - 1) {
            return "must be host:port, was '" + b + "'";
        }
        String host = b.substring(0, colon);
        String port = b.substring(colon + 1);
        if (!validHost(host)) {
            return "has an invalid host: '" + host + "'";
        }
        if (port.length() > 5 || !port.chars().allMatch(c -> c >= '0' && c <= '9')) {
            return "has an invalid port: '" + port + "'";
        }
        int n = Integer.parseInt(port);
        if (n < 1 || n > 65535) {
            return "port must be 1 to 65535, was " + n;
        }
        return null;
    }

    private static boolean validHost(String host) {
        if (host.startsWith("[") && host.endsWith("]")) {
            String inner = host.substring(1, host.length() - 1);
            return !inner.isEmpty() && inner.chars().allMatch(c -> Character.digit(c, 16) >= 0 || c == ':' || c == '.');
        }
        if (host.isEmpty() || host.charAt(0) == '-' || host.charAt(0) == '.') {
            return false;
        }
        return host.chars().allMatch(c -> (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9') || c == '-' || c == '.');
    }

    /** Reads typed fields from a parsed document and records a problem for each one that is missing or wrong. */
    private static final class Reader {
        private final Map<?, ?> map;
        private final List<String> problems = new ArrayList<>();

        Reader(Map<?, ?> map) {
            this.map = map;
        }

        private Object take(String key) {
            if (!map.containsKey(key)) {
                problems.add("missing field: " + key);
                return MISSING;
            }
            return map.get(key);
        }

        private void wrongType(String key, String type) {
            problems.add("field " + key + " must be " + type);
        }

        long integer(String key) {
            Object o = take(key);
            if (o == MISSING) {
                return 0;
            }
            if (o instanceof Long l) {
                return l;
            }
            wrongType(key, "an integer");
            return 0;
        }

        int intValue(String key) {
            long v = integer(key);
            if (v < Integer.MIN_VALUE || v > Integer.MAX_VALUE) {
                problems.add("field " + key + " is out of range");
                return 0;
            }
            return (int) v;
        }

        double decimal(String key) {
            Object o = take(key);
            if (o == MISSING) {
                return 0;
            }
            if (o instanceof Double d) {
                return d;
            }
            if (o instanceof Long l) {
                return l;
            }
            wrongType(key, "a number");
            return 0;
        }

        boolean bool(String key) {
            Object o = take(key);
            if (o == MISSING) {
                return false;
            }
            if (o instanceof Boolean b) {
                return b;
            }
            wrongType(key, "true or false");
            return false;
        }

        String text(String key) {
            Object o = take(key);
            if (o == MISSING) {
                return null;
            }
            if (o instanceof String s) {
                return s;
            }
            wrongType(key, "a string");
            return null;
        }

        List<String> texts(String key) {
            Object o = take(key);
            if (o == MISSING) {
                return List.of();
            }
            if (!(o instanceof List<?> list)) {
                wrongType(key, "an array of strings");
                return List.of();
            }
            List<String> out = new ArrayList<>();
            for (Object item : list) {
                if (item instanceof String s) {
                    out.add(s);
                } else {
                    wrongType(key, "an array of strings");
                    return List.of();
                }
            }
            return out;
        }
    }
}
