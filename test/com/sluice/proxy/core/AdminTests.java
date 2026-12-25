package com.sluice.proxy.core;

import com.sluice.proxy.backend.Fixtures;
import com.sluice.proxy.backend.ScriptedBackend;
import com.sluice.proxy.config.ConfigSnapshot;
import com.sluice.proxy.config.ConfigStore;
import com.sluice.proxy.protocol.HttpMessage;
import com.sluice.proxy.testing.T;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

public final class AdminTests {

    static final String TOKEN = "a".repeat(40);
    private static final String LOOPBACK_HOST = "127.0.0.1";

    private AdminTests() {
    }

    /** Proxy, admin server and one echo backend, all on ephemeral loopback ports. */
    static final class Stack implements AutoCloseable {
        final ConfigStore store;
        final ReverseProxyServer proxy;
        final AdminServer admin;
        final ScriptedBackend backend;

        Stack(Fixtures.Cfg cfg, ScriptedBackend backend) throws IOException {
            this.backend = backend;
            store = ConfigStore.inMemory(cfg.build());
            proxy = new ReverseProxyServer(store);
            proxy.start(0);
            admin = new AdminServer(store, proxy, TOKEN, false);
            admin.start(0);
        }

        int adminPort() {
            return admin.port();
        }

        @Override
        public void close() throws IOException {
            admin.close();
            proxy.close();
            store.close();
            backend.close();
        }
    }

    public static void register() {
        T.test("admin: no token or a wrong token is 401", AdminTests::authRequired);
        T.test("admin: a Host that is not loopback is 403", AdminTests::hostCheck);
        T.test("admin: PUT without If-Match is 428", AdminTests::missingIfMatch);
        T.test("admin: stale If-Match is 409 and changes nothing", AdminTests::staleIfMatch);
        T.test("admin: invalid config gives 400 with every problem and changes nothing", AdminTests::invalidConfig);
        T.test("admin: valid PUT gets a new ETag and takes effect without restart", AdminTests::validPut);
        T.test("admin: the server is bound to the loopback address", AdminTests::loopbackBind);
        T.test("admin: other methods are 405 with Allow, other paths are 404", AdminTests::methodsAndPaths);
        T.test("admin: metrics text has the required counters", AdminTests::metrics);
        T.test("admin: a short token is refused", AdminTests::shortToken);
        T.test("admin: lowest and highest allowed value of every field apply with no listener failure",
                AdminTests::extremes);
    }

    static HttpMessage admin(int port, String method, String target, String host, String token,
            String ifMatch, String body) throws IOException {
        StringBuilder sb = new StringBuilder(method + " " + target + " HTTP/1.1\r\nHost: " + host + "\r\n");
        if (token != null) {
            sb.append("Authorization: Bearer ").append(token).append("\r\n");
        }
        if (ifMatch != null) {
            sb.append("If-Match: ").append(ifMatch).append("\r\n");
        }
        if (body != null) {
            sb.append("Content-Type: application/json\r\nContent-Length: ")
                    .append(body.getBytes(java.nio.charset.StandardCharsets.UTF_8).length).append("\r\n");
        }
        sb.append("\r\n");
        if (body != null) {
            sb.append(body);
        }
        return Fixtures.raw(port, sb.toString());
    }

    private static HttpMessage getConfig(Stack s) throws IOException {
        return admin(s.adminPort(), "GET", "/config", LOOPBACK_HOST, TOKEN, null, null);
    }

    private static HttpMessage putConfig(Stack s, long version, String json) throws IOException {
        return admin(s.adminPort(), "PUT", "/config", LOOPBACK_HOST, TOKEN, "\"" + version + "\"", json);
    }

    private static long versionOf(HttpMessage r) {
        String etag = r.getHeader("ETag");
        return Long.parseLong(etag.substring(1, etag.length() - 1));
    }

    private static Fixtures.Cfg cfgFor(ScriptedBackend b) {
        return new Fixtures.Cfg(b.address());
    }

    private static void authRequired() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo());
                Stack s = new Stack(cfgFor(b), b)) {
            T.eq(401, admin(s.adminPort(), "GET", "/config", LOOPBACK_HOST, null, null, null).getStatusCode(),
                    "no token");
            T.eq(401, admin(s.adminPort(), "GET", "/config", LOOPBACK_HOST, "b".repeat(40), null, null)
                    .getStatusCode(), "wrong token");
            T.eq(401, admin(s.adminPort(), "PUT", "/config", LOOPBACK_HOST, "b".repeat(40), "\"0\"",
                    cfgFor(b).build().toJson()).getStatusCode(), "wrong token on PUT");
            T.eq(200, getConfig(s).getStatusCode(), "right token");
        }
    }

    private static void hostCheck() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo());
                Stack s = new Stack(cfgFor(b), b)) {
            T.eq(403, admin(s.adminPort(), "GET", "/config", "evil.example", TOKEN, null, null).getStatusCode(),
                    "foreign Host");
            T.eq(200, admin(s.adminPort(), "GET", "/config", "localhost:8082", TOKEN, null, null).getStatusCode(),
                    "localhost Host");
        }
    }

    private static void missingIfMatch() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo());
                Stack s = new Stack(cfgFor(b), b)) {
            HttpMessage r = admin(s.adminPort(), "PUT", "/config", LOOPBACK_HOST, TOKEN, null,
                    cfgFor(b).build().toJson());
            T.eq(428, r.getStatusCode(), "status");
            T.eq(0L, versionOf(getConfig(s)), "version unchanged");
        }
    }

    private static void staleIfMatch() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo());
                Stack s = new Stack(cfgFor(b), b)) {
            HttpMessage r = putConfig(s, 5, cfgFor(b).build().toJson());
            T.eq(409, r.getStatusCode(), "stale version");
            T.eq(0L, versionOf(getConfig(s)), "version unchanged");
        }
    }

    private static void invalidConfig() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo());
                Stack s = new Stack(cfgFor(b), b)) {
            Fixtures.Cfg bad = cfgFor(b);
            bad.capacity = 0;
            bad.weightHigh = 0;
            bad.healthFailures = 0;
            HttpMessage r = putConfig(s, 0, bad.build().toJson());
            T.eq(400, r.getStatusCode(), "status");
            String body = r.getBodyAsString();
            T.check(body.contains("bucketCapacity") && body.contains("weightHigh")
                    && body.contains("healthFailures"), "every problem listed, body was " + body);
            T.eq(0L, versionOf(getConfig(s)), "version unchanged");
            T.eq(cfgFor(b).build().toJson(), getConfig(s).getBodyAsString(), "content unchanged");
        }
    }

    private static void validPut() throws Exception {
        try (ScriptedBackend b1 = new ScriptedBackend(ScriptedBackend.respondWith(200, "old"));
                ScriptedBackend b2 = new ScriptedBackend(ScriptedBackend.respondWith(200, "new"));
                Stack s = new Stack(cfgFor(b1), b1)) {
            HttpMessage before = Fixtures.get(s.proxy.port(), "/before");
            T.eq("old", before.getBodyAsString(), "served by the first backend");

            HttpMessage put = putConfig(s, 0, cfgFor(b2).build().toJson());
            T.eq(200, put.getStatusCode(), "PUT status");
            T.eq(1L, versionOf(put), "new ETag");
            T.eq("false", put.getHeader("X-Sluice-Durable"), "in-memory config says so");
            T.eq("new", Fixtures.get(s.proxy.port(), "/after").getBodyAsString(), "backend list took effect");

            Fixtures.Cfg limits = cfgFor(b2);
            limits.capacity = 1;
            limits.refill = 0.001;
            HttpMessage put2 = putConfig(s, 1, limits.build().toJson());
            T.eq(200, put2.getStatusCode(), "second PUT status");
            T.eq(200, Fixtures.get(s.proxy.port(), "/one", "X-Client-ID: x").getStatusCode(), "first allowed");
            T.eq(429, Fixtures.get(s.proxy.port(), "/two", "X-Client-ID: y").getStatusCode(),
                    "limit took effect without restart");
            T.eq(2L, versionOf(getConfig(s)), "GET shows the new version");
        }
    }

    private static void loopbackBind() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo());
                Stack s = new Stack(cfgFor(b), b)) {
            T.check(s.admin.address().isLoopbackAddress(), "admin bound to " + s.admin.address());
        }
    }

    private static void methodsAndPaths() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo());
                Stack s = new Stack(cfgFor(b), b)) {
            HttpMessage post = admin(s.adminPort(), "POST", "/config", LOOPBACK_HOST, TOKEN, null, "{}");
            T.eq(405, post.getStatusCode(), "POST /config");
            T.check(post.getHeader("Allow") != null && post.getHeader("Allow").contains("GET"), "Allow lists GET");
            T.eq(404, admin(s.adminPort(), "GET", "/nope", LOOPBACK_HOST, TOKEN, null, null).getStatusCode(),
                    "unknown path");
        }
    }

    private static void metrics() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo());
                Stack s = new Stack(cfgFor(b), b)) {
            Fixtures.get(s.proxy.port(), "/m1");
            Fixtures.get(s.proxy.port(), "/m1");
            HttpMessage m = admin(s.adminPort(), "GET", "/metrics", LOOPBACK_HOST, TOKEN, null, null);
            T.eq(200, m.getStatusCode(), "status");
            String text = m.getBodyAsString();
            for (String needle : new String[] {"sluice_config_version 0", "sluice_requests_total{class=\"2xx\"}",
                    "sluice_cache_hits_total 1", "sluice_cache_misses_total 1", "sluice_cache_entries 1",
                    "sluice_queue_length{class=\"high\"}", "sluice_rate_limited_total",
                    "sluice_backend_up{backend=\"" + b.address() + "\"} 1",
                    "sluice_backend_failures_total{backend=\"" + b.address() + "\"}"}) {
                T.check(text.contains(needle), "metrics contain " + needle);
            }
        }
    }

    private static void shortToken() {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo());
                ConfigStore store = ConfigStore.inMemory(cfgFor(b).build());
                ReverseProxyServer proxy = new ReverseProxyServer(store)) {
            T.throwsA(IllegalArgumentException.class, () -> new AdminServer(store, proxy, "short", false));
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    /** Each case moves one field to its lowest or highest allowed value, with the companion field it needs. */
    private static void extremes() throws Exception {
        List<Consumer<Fixtures.Cfg>> cases = new ArrayList<>();
        cases.add(c -> c.capacity = 1);
        cases.add(c -> c.capacity = 10_000);
        cases.add(c -> c.refill = 0.001);
        cases.add(c -> c.refill = 10_000);
        cases.add(c -> c.maxClients = 1);
        cases.add(c -> c.maxClients = 10_000);
        cases.add(c -> c.leakMs = 1);
        cases.add(c -> c.leakMs = 60_000);
        cases.add(c -> c.weightHigh = 1);
        cases.add(c -> c.weightHigh = 100);
        cases.add(c -> c.weightNormal = 1);
        cases.add(c -> c.weightNormal = 100);
        cases.add(c -> c.weightLow = 1);
        cases.add(c -> c.weightLow = 100);
        cases.add(c -> c.queueCapacity = 1);
        cases.add(c -> c.queueCapacity = 10_000);
        cases.add(c -> c.cacheTtlMs = 0);
        cases.add(c -> c.cacheTtlMs = 86_400_000L);
        cases.add(c -> c.cacheMaxEntries = 0);
        cases.add(c -> c.cacheMaxEntries = 100_000);
        cases.add(c -> {
            c.cacheMaxBytes = 0;
            c.cacheMaxEntryBytes = 0;
        });
        cases.add(c -> c.cacheMaxBytes = 1L << 30);
        cases.add(c -> c.cacheMaxEntryBytes = 8 << 20);
        cases.add(c -> {
            c.connectTimeoutMs = 60_000;
            c.requestTimeoutMs = 600_000;
        });
        cases.add(c -> {
            c.connectTimeoutMs = 1;
            c.requestTimeoutMs = 1;
        });
        cases.add(c -> c.readTimeoutMs = 1);
        cases.add(c -> c.readTimeoutMs = 600_000);
        cases.add(c -> c.clientHeadTimeoutMs = 1);
        cases.add(c -> c.clientHeadTimeoutMs = 600_000);
        cases.add(c -> c.healthIntervalMs = 100);
        cases.add(c -> c.healthIntervalMs = 600_000);
        cases.add(c -> c.healthFailures = 1);
        cases.add(c -> c.healthFailures = 100);
        cases.add(c -> c.healthSuccesses = 1);
        cases.add(c -> c.healthSuccesses = 100);
        cases.add(c -> c.trustClientId = true);

        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.respondWith(200, "ok"));
                Stack s = new Stack(cfgFor(b), b)) {
            long version = 0;
            for (int i = 0; i < cases.size(); i++) {
                Fixtures.Cfg c = cfgFor(b);
                cases.get(i).accept(c);
                HttpMessage r = putConfig(s, version, c.build().toJson());
                T.eq(200, r.getStatusCode(), "case " + i + " accepted: " + r.getBodyAsString());
                version = versionOf(r);
            }
            Fixtures.Cfg restore = cfgFor(b);
            HttpMessage r = putConfig(s, version, restore.build().toJson());
            T.eq(200, r.getStatusCode(), "restore accepted");
            T.eq(0L, s.proxy.listenerFailures(), "no config listener failed");
            T.eq(200, Fixtures.get(s.proxy.port(), "/still-answers").getStatusCode(), "proxy still answers");
        }
    }
}
