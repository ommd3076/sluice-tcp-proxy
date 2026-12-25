package com.sluice.proxy.backend;

import com.sluice.proxy.config.ConfigSnapshot;
import com.sluice.proxy.protocol.HttpMessage;
import com.sluice.proxy.protocol.HttpMessageParser;
import com.sluice.proxy.testing.T;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

public final class PoolTests {

    private PoolTests() {
    }

    public static void register() {
        T.test("pool: round robin spreads requests over healthy backends", PoolTests::roundRobin);
        T.test("pool: POST is not sent twice when the backend closes after reading it", PoolTests::postNotResent);
        T.test("pool: POST that stalls after being sent is 504 and not retried", PoolTests::postStallNotResent);
        T.test("pool: POST is served by the second backend when the first refuses the connection",
                PoolTests::postFailsOverOnRefusal);
        T.test("pool: GET fails over when the first backend closes without answering", PoolTests::getFailsOver);
        T.test("pool: all backends down gives 503", PoolTests::allDownGives503);
        T.test("pool: stalled GET gives 504 within the budget", PoolTests::stalledGetGives504);
        T.test("pool: malformed backend response gives 502", PoolTests::malformedGives502);
        T.test("pool: health needs 3 failures to go DOWN and 2 successes to come UP", PoolTests::hysteresis);
        T.test("pool: one hanging backend does not delay the probes of the others", PoolTests::hangingProbe);
        T.test("pool: no second probe starts while one is running for the same backend", PoolTests::noOverlap);
        T.test("pool: reconfigure keeps health of kept backends and drops removed ones", PoolTests::reconfigureKeeps);
        T.test("pool: an old request's outcome does not touch the pool after its backend was removed",
                PoolTests::staleOutcome);
        T.test("pool: close stops every thread the pool started", PoolTests::closeStopsThreads);
    }

    private static HttpMessage request(String raw) throws IOException {
        return HttpMessageParser.parse(new ByteArrayInputStream(raw.getBytes(StandardCharsets.ISO_8859_1)));
    }

    private static HttpMessage get() throws IOException {
        return request("GET /x HTTP/1.1\r\nHost: t\r\n\r\n");
    }

    private static HttpMessage post(String body) throws IOException {
        return request("POST /x HTTP/1.1\r\nHost: t\r\nContent-Length: " + body.length() + "\r\n\r\n" + body);
    }

    private static long in(long ms) {
        return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(ms);
    }

    private static String deadAddress() throws IOException {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo())) {
            return b.address();
        }
    }

    private static void roundRobin() throws Exception {
        try (ScriptedBackend a = new ScriptedBackend(ScriptedBackend.echo());
                ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo());
                BackendPoolManager pool = new BackendPoolManager(cfg(a, b).build())) {
            for (int i = 0; i < 4; i++) {
                pool.forward(get(), cfg(a, b).build(), in(3000));
            }
            T.eq(2, a.requestCount(), "backend A share");
            T.eq(2, b.requestCount(), "backend B share");
        }
    }

    private static void postNotResent() throws Exception {
        try (ScriptedBackend a = new ScriptedBackend(ScriptedBackend.closeWithoutAnswer());
                ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo());
                BackendPoolManager pool = new BackendPoolManager(cfg(a, b).build())) {
            ConfigSnapshot c = cfg(a, b).build();
            BackendPoolManager.ForwardException e = T.throwsA(BackendPoolManager.ForwardException.class,
                    () -> pool.forward(post("hello"), c, in(3000)));
            T.eq(502, e.status(), "broken answer status");
            T.eq(1, a.requestCount(), "A reached once");
            T.eq(0, b.requestCount(), "B never reached");
        }
    }

    private static void postStallNotResent() throws Exception {
        try (ScriptedBackend a = new ScriptedBackend(ScriptedBackend.echo());
                ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo());
                BackendPoolManager pool = new BackendPoolManager(cfg(a, b).build())) {
            a.setHandler(a.stallForever());
            ConfigSnapshot c = cfg(a, b).build();
            long t0 = System.nanoTime();
            BackendPoolManager.ForwardException e = T.throwsA(BackendPoolManager.ForwardException.class,
                    () -> pool.forward(post("hello"), c, in(600)));
            long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
            T.eq(504, e.status(), "timeout status");
            T.check(ms < 2500, "answer within budget, took " + ms + " ms");
            T.eq(1, a.requestCount(), "A reached once");
            T.eq(0, b.requestCount(), "B never reached");
        }
    }

    private static void postFailsOverOnRefusal() throws Exception {
        String dead = deadAddress();
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo())) {
            ConfigSnapshot c = new Fixtures.Cfg(dead, b.address()).build();
            BackendPoolManager pool = new BackendPoolManager(c);
            try {
            HttpMessage r = pool.forward(post("payload"), c, in(3000));
            T.eq(200, r.getStatusCode(), "status");
            T.eq("payload", r.getBodyAsString(), "served by the second backend");
            } finally {
                pool.close();
            }
        }
    }

    private static void getFailsOver() throws Exception {
        try (ScriptedBackend a = new ScriptedBackend(ScriptedBackend.closeWithoutAnswer());
                ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo());
                BackendPoolManager pool = new BackendPoolManager(cfg(a, b).build())) {
            HttpMessage r = pool.forward(get(), cfg(a, b).build(), in(3000));
            T.eq(200, r.getStatusCode(), "status");
            T.eq(1, a.requestCount(), "A tried once");
            T.eq(1, b.requestCount(), "B served it");
        }
    }

    private static void allDownGives503() throws Exception {
        ConfigSnapshot c = new Fixtures.Cfg(deadAddress(), deadAddress()).build();
        try (BackendPoolManager pool = new BackendPoolManager(c)) {
            BackendPoolManager.ForwardException e = T.throwsA(BackendPoolManager.ForwardException.class,
                    () -> pool.forward(get(), c, in(3000)));
            T.eq(503, e.status(), "all down");
        }
    }

    private static void stalledGetGives504() throws Exception {
        try (ScriptedBackend a = new ScriptedBackend(ScriptedBackend.echo());
                BackendPoolManager pool = new BackendPoolManager(cfg(a).build())) {
            a.setHandler(a.stallForever());
            ConfigSnapshot c = cfg(a).build();
            long t0 = System.nanoTime();
            BackendPoolManager.ForwardException e = T.throwsA(BackendPoolManager.ForwardException.class,
                    () -> pool.forward(get(), c, in(600)));
            long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
            T.eq(504, e.status(), "timeout status");
            T.check(ms < 2500, "answer within budget, took " + ms + " ms");
        }
    }

    private static void malformedGives502() throws Exception {
        try (ScriptedBackend a = new ScriptedBackend(ScriptedBackend.malformed());
                BackendPoolManager pool = new BackendPoolManager(cfg(a).build())) {
            ConfigSnapshot c = cfg(a).build();
            BackendPoolManager.ForwardException e = T.throwsA(BackendPoolManager.ForwardException.class,
                    () -> pool.forward(get(), c, in(3000)));
            T.eq(502, e.status(), "malformed answer");
        }
    }

    private static void hysteresis() throws Exception {
        try (ScriptedBackend a = new ScriptedBackend(ScriptedBackend.echo());
                BackendPoolManager pool = new BackendPoolManager(cfg(a).build())) {
            a.setHealth(ScriptedBackend.Health.FAIL);
            pool.probeNow().get(10, TimeUnit.SECONDS);
            pool.probeNow().get(10, TimeUnit.SECONDS);
            T.check(pool.status().get(0).up(), "still UP after 2 failures");
            pool.probeNow().get(10, TimeUnit.SECONDS);
            T.check(!pool.status().get(0).up(), "DOWN after 3 failures");
            a.setHealth(ScriptedBackend.Health.OK);
            pool.probeNow().get(10, TimeUnit.SECONDS);
            T.check(!pool.status().get(0).up(), "still DOWN after 1 success");
            pool.probeNow().get(10, TimeUnit.SECONDS);
            T.check(pool.status().get(0).up(), "UP after 2 successes");
        }
    }

    private static void hangingProbe() throws Exception {
        try (ScriptedBackend hang = new ScriptedBackend(ScriptedBackend.echo());
                ScriptedBackend bad = new ScriptedBackend(ScriptedBackend.echo())) {
            hang.setHealth(ScriptedBackend.Health.HANG);
            bad.setHealth(ScriptedBackend.Health.FAIL);
            Fixtures.Cfg c = cfg(hang, bad);
            c.readTimeoutMs = 3000;
            try (BackendPoolManager pool = new BackendPoolManager(c.build())) {
                CompletableFuture<Void> round = pool.probeNow();
                T.eventually(1500, () -> pool.status().get(1).failures() >= 1,
                        "the healthy-looking probe of the other backend finished while one hangs");
                T.check(!round.isDone(), "the round is still waiting for the hanging probe");
                round.get(10, TimeUnit.SECONDS);
            }
        }
    }

    private static void noOverlap() throws Exception {
        try (ScriptedBackend hang = new ScriptedBackend(ScriptedBackend.echo())) {
            hang.setHealth(ScriptedBackend.Health.HANG);
            Fixtures.Cfg c = cfg(hang);
            c.readTimeoutMs = 2500;
            try (BackendPoolManager pool = new BackendPoolManager(c.build())) {
                pool.probeNow();
                T.eventually(2000, () -> hang.acceptedCount() == 1, "first probe connected");
                pool.probeNow();
                Thread.sleep(300);
                T.eq(1, hang.acceptedCount(), "no second connection while the first probe is running");
            }
        }
    }

    private static void reconfigureKeeps() throws Exception {
        try (ScriptedBackend a = new ScriptedBackend(ScriptedBackend.echo());
                ScriptedBackend c = new ScriptedBackend(ScriptedBackend.echo());
                ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo())) {
            a.setHealth(ScriptedBackend.Health.FAIL);
            try (BackendPoolManager pool = new BackendPoolManager(cfg(a, b).build())) {
                for (int i = 0; i < 3; i++) {
                    pool.probeNow().get(10, TimeUnit.SECONDS);
                }
                T.check(!pool.status().get(0).up(), "A DOWN before reconfigure");
                pool.reconfigure(cfg(a, c).build());
                List<BackendPoolManager.BackendStatus> s = pool.status();
                T.eq(2, s.size(), "B removed, C added");
                T.eq(a.address(), s.get(0).address(), "order follows config");
                T.check(!s.get(0).up(), "A keeps its DOWN state");
                T.check(s.get(1).up(), "new C starts UP");
            }
        }
    }

    private static void staleOutcome() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo());
                BackendPoolManager pool = new BackendPoolManager(new Fixtures.Cfg(deadAddress(), b.address()).build())) {
            ConfigSnapshot oldCfg = new Fixtures.Cfg(deadAddress(), b.address()).build();
            ConfigSnapshot newCfg = cfg(b).build();
            pool.reconfigure(newCfg);
            HttpMessage r = pool.forward(get(), oldCfg, in(3000));
            T.eq(200, r.getStatusCode(), "served by B");
            List<BackendPoolManager.BackendStatus> s = pool.status();
            T.eq(1, s.size(), "removed backend is not re-added by an old request");
            T.eq(0L, s.get(0).failures(), "B's health was not touched");
        }
    }

    private static void closeStopsThreads() throws Exception {
        try (ScriptedBackend a = new ScriptedBackend(ScriptedBackend.echo())) {
            BackendPoolManager pool = new BackendPoolManager(cfg(a).build());
            pool.probeNow().get(10, TimeUnit.SECONDS);
            pool.close();
            T.eventually(5000, () -> countThreads("sluice-probe", "sluice-health", "sluice-watchdog") == 0,
                    "pool threads still alive after close");
        }
    }

    public static long countThreads(String... prefixes) {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.isAlive())
                .filter(t -> {
                    for (String p : prefixes) {
                        if (t.getName().startsWith(p)) {
                            return true;
                        }
                    }
                    return false;
                }).count();
    }

    private static Fixtures.Cfg cfg(ScriptedBackend... backends) {
        String[] addresses = new String[backends.length];
        for (int i = 0; i < backends.length; i++) {
            addresses[i] = backends[i].address();
        }
        return new Fixtures.Cfg(addresses);
    }
}
