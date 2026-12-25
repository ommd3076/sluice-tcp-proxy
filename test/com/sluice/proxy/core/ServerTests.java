package com.sluice.proxy.core;

import com.sluice.proxy.backend.Fixtures;
import com.sluice.proxy.backend.PoolTests;
import com.sluice.proxy.backend.ScriptedBackend;
import com.sluice.proxy.config.ConfigStore;
import com.sluice.proxy.protocol.HttpMessage;
import com.sluice.proxy.scheduling.WeightedFairQueueScheduler.Priority;
import com.sluice.proxy.testing.T;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public final class ServerTests {

    private ServerTests() {
    }

    /** A running proxy on an ephemeral port with its own in-memory config store. */
    static final class Harness implements AutoCloseable {
        final ConfigStore store;
        final ReverseProxyServer server;
        final int port;

        Harness(Fixtures.Cfg cfg) throws IOException {
            store = ConfigStore.inMemory(cfg.build());
            server = new ReverseProxyServer(store);
            server.start(0);
            port = server.port();
        }

        @Override
        public void close() throws IOException {
            server.close();
            store.close();
        }
    }

    public static void register() {
        T.test("server: 100 concurrent clients each get their own echo", ServerTests::hundredClients);
        T.test("server: 50 parallel identical GETs reach the backend once", ServerTests::singleFlight);
        T.test("server: private (Authorization) responses are not shared between clients", ServerTests::notShared);
        T.test("server: request smuggling shapes are 400 and reach no backend", ServerTests::smuggling);
        T.test("server: hop-by-hop headers do not reach the backend", ServerTests::hopByHop);
        T.test("server: changing X-Client-ID does not bypass the limiter unless trust is on", ServerTests::clientIdTrust);
        T.test("server: 429 carries Retry-After", ServerTests::retryAfter);
        T.test("server: a stalled backend gives 504 within the budget, without internal text",
                ServerTests::timeout504);
        T.test("server: a full WFQ gives 503 with Retry-After", ServerTests::queueFull);
        T.test("server: X-Forwarded-For is appended and Host is kept", ServerTests::forwardedFor);
        T.test("server: a write invalidates the cached GET (MISS, HIT, PUT, MISS)", ServerTests::invalidation);
        T.test("server: HEAD gets headers and no body", ServerTests::headNoBody);
        T.test("server: 200 idle connections do not block a request and are closed at the head deadline",
                ServerTests::idleConnections);
        T.test("server: a client that never reads its response is cut off", ServerTests::neverReadingClient);
        T.test("server: graceful shutdown finishes a request in flight and refuses new connections",
                ServerTests::gracefulShutdown);
        T.test("server: a queued request that times out leaves the queue at once and is never sent",
                ServerTests::queuedTimeout);
        T.test("server: close leaves no proxy thread running", ServerTests::closeLeavesNoThreads);
    }

    private static void hundredClients() throws Exception {
        Fixtures.Cfg cfg = new Fixtures.Cfg();
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo())) {
            cfg = new Fixtures.Cfg(b.address());
            cfg.capacity = 10_000;
            cfg.refill = 10_000;
            try (Harness h = new Harness(cfg)) {
                ExecutorService ex = Executors.newFixedThreadPool(100);
                List<Future<String>> results = new ArrayList<>();
                for (int i = 0; i < 100; i++) {
                    String body = "client-" + i + "-" + System.nanoTime();
                    results.add(ex.submit(() -> {
                        HttpMessage r = Fixtures.post(h.port, "/echo", body);
                        return r.getStatusCode() == 200 ? r.getBodyAsString() : "status " + r.getStatusCode();
                    }));
                }
                for (int i = 0; i < 100; i++) {
                    String got = results.get(i).get(20, TimeUnit.SECONDS);
                    T.check(got.startsWith("client-" + i + "-"), "client " + i + " got '" + got + "'");
                }
                ex.shutdownNow();
            }
        }
    }

    private static void singleFlight() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.slowEcho(300))) {
            try (Harness h = new Harness(new Fixtures.Cfg(b.address()))) {
                ExecutorService ex = Executors.newFixedThreadPool(50);
                List<Future<HttpMessage>> rs = new ArrayList<>();
                for (int i = 0; i < 50; i++) {
                    rs.add(ex.submit((Callable<HttpMessage>) () -> Fixtures.get(h.port, "/same")));
                }
                for (Future<HttpMessage> f : rs) {
                    HttpMessage r = f.get(20, TimeUnit.SECONDS);
                    T.eq(200, r.getStatusCode(), "status");
                }
                ex.shutdownNow();
                T.eq(1, b.requestCount(), "backend calls");
            }
        }
    }

    private static void notShared() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo())) {
            try (Harness h = new Harness(new Fixtures.Cfg(b.address()))) {
                HttpMessage first = Fixtures.get(h.port, "/private", "Authorization: Bearer alice");
                HttpMessage second = Fixtures.get(h.port, "/private", "Authorization: Bearer bob");
                T.eq("BYPASS", first.getHeader("X-Cache"), "first X-Cache");
                T.eq("BYPASS", second.getHeader("X-Cache"), "second X-Cache");
                T.eq(2, b.requestCount(), "both reached the backend");
            }
        }
    }

    private static void smuggling() throws Exception {
        String[] bad = {
                "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
                "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nContent-Length: 5\r\n\r\nhello",
                "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: +5\r\n\r\nhello",
                "POST / HTTP/1.1\r\nHost: x\r\nContent-Length : 5\r\n\r\nhello",
                "GET / HTTP/1.1\r\nHost: x\r\nHost: y\r\n\r\n",
        };
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo())) {
            try (Harness h = new Harness(new Fixtures.Cfg(b.address()))) {
                for (String raw : bad) {
                    HttpMessage r = Fixtures.raw(h.port, raw);
                    T.eq(400, r.getStatusCode(), "status for " + raw.split("\r\n")[0]);
                }
                T.eq(0, b.requestCount(), "no smuggled request reached the backend");
            }
        }
    }

    private static void hopByHop() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo())) {
            try (Harness h = new Harness(new Fixtures.Cfg(b.address()))) {
                HttpMessage r = Fixtures.get(h.port, "/hop", "Proxy-Connection: keep-alive",
                        "Keep-Alive: timeout=5", "Connection: X-Secret", "X-Secret: s1", "X-Keep: yes");
                T.eq(200, r.getStatusCode(), "status");
                HttpMessage seen = b.requests().get(0);
                T.check(seen.getHeader("Proxy-Connection") == null, "Proxy-Connection removed");
                T.check(seen.getHeader("Keep-Alive") == null, "Keep-Alive removed");
                T.check(seen.getHeader("X-Secret") == null, "header named in Connection removed");
                T.eq("yes", seen.getHeader("X-Keep"), "end-to-end header kept");
                T.eq("localhost", seen.getHeader("Host"), "Host kept");
            }
        }
    }

    private static void clientIdTrust() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo())) {
            Fixtures.Cfg cfg = new Fixtures.Cfg(b.address());
            cfg.capacity = 2;
            cfg.refill = 0.001;
            try (Harness h = new Harness(cfg)) {
                int ok = 0;
                int limited = 0;
                for (int i = 0; i < 3; i++) {
                    HttpMessage r = Fixtures.get(h.port, "/id" + i, "X-Client-ID: id-" + i);
                    if (r.getStatusCode() == 200) {
                        ok++;
                    } else if (r.getStatusCode() == 429) {
                        limited++;
                    }
                }
                T.eq(2, ok, "untrusted: allowed by the bucket");
                T.eq(1, limited, "untrusted: changing the id did not give a new bucket");
            }
            cfg.trustClientId = true;
            try (Harness h = new Harness(cfg)) {
                for (int i = 0; i < 3; i++) {
                    HttpMessage r = Fixtures.get(h.port, "/trust" + i, "X-Client-ID: trusted-" + i);
                    T.eq(200, r.getStatusCode(), "trusted id " + i + " has its own bucket");
                }
            }
        }
    }

    private static void retryAfter() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo())) {
            Fixtures.Cfg cfg = new Fixtures.Cfg(b.address());
            cfg.capacity = 1;
            cfg.refill = 0.001;
            try (Harness h = new Harness(cfg)) {
                Fixtures.get(h.port, "/ra1");
                HttpMessage r = Fixtures.get(h.port, "/ra2");
                T.eq(429, r.getStatusCode(), "limited");
                T.check(r.getHeader("Retry-After") != null, "Retry-After present");
            }
        }
    }

    private static void timeout504() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo())) {
            b.setHandler(b.stallForever());
            Fixtures.Cfg cfg = new Fixtures.Cfg(b.address());
            cfg.requestTimeoutMs = 600;
            try (Harness h = new Harness(cfg)) {
                long t0 = System.nanoTime();
                HttpMessage r = Fixtures.get(h.port, "/slow");
                long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                T.eq(504, r.getStatusCode(), "status");
                T.check(ms < 3000, "answered within budget, took " + ms + " ms");
                T.check(!r.getBodyAsString().contains("Exception"), "no internal exception text");
            }
        }
    }

    private static void queueFull() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.slowEcho(1000))) {
            Fixtures.Cfg cfg = new Fixtures.Cfg(b.address());
            cfg.queueCapacity = 1;
            try (Harness h = new Harness(cfg)) {
                ExecutorService ex = Executors.newFixedThreadPool(60);
                List<Future<HttpMessage>> rs = new ArrayList<>();
                for (int i = 0; i < 60; i++) {
                    int n = i;
                    rs.add(ex.submit(() -> Fixtures.get(h.port, "/q" + n)));
                }
                int rejected = 0;
                for (Future<HttpMessage> f : rs) {
                    HttpMessage r = f.get(30, TimeUnit.SECONDS);
                    if (r.getStatusCode() == 503) {
                        rejected++;
                        T.check(r.getHeader("Retry-After") != null, "503 has Retry-After");
                    }
                }
                ex.shutdownNow();
                T.check(rejected > 0, "some requests were refused with 503, got " + rejected);
            }
        }
    }

    private static void forwardedFor() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo())) {
            try (Harness h = new Harness(new Fixtures.Cfg(b.address()))) {
                Fixtures.get(h.port, "/x1");
                Fixtures.get(h.port, "/x2", "X-Forwarded-For: 10.0.0.1");
                T.eq("127.0.0.1", b.requests().get(0).getHeader("X-Forwarded-For"), "XFF added");
                T.eq("10.0.0.1, 127.0.0.1", b.requests().get(1).getHeader("X-Forwarded-For"), "XFF appended");
                Fixtures.get(h.port, "/x3", "X-Forwarded-For: 10.0.0.1", "X-Forwarded-For: 10.0.0.2");
                T.eq(List.of("10.0.0.1, 10.0.0.2, 127.0.0.1"), b.requests().get(2).getHeaders("X-Forwarded-For"),
                        "repeated XFF lines are joined");
            }
        }
    }

    private static void invalidation() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo())) {
            try (Harness h = new Harness(new Fixtures.Cfg(b.address()))) {
                T.eq("MISS", Fixtures.get(h.port, "/c").getHeader("X-Cache"), "first GET");
                T.eq("HIT", Fixtures.get(h.port, "/c").getHeader("X-Cache"), "second GET");
                Fixtures.post(h.port, "/c", "changed");
                T.eq("MISS", Fixtures.get(h.port, "/c").getHeader("X-Cache"), "GET after a write");
                T.eq(3, b.requestCount(), "backend saw GET, POST and GET again");
            }
        }
    }

    private static void headNoBody() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo())) {
            try (Harness h = new Harness(new Fixtures.Cfg(b.address()))) {
                HttpMessage r = Fixtures.raw(h.port, "HEAD /head HTTP/1.1\r\nHost: localhost\r\n\r\n");
                T.eq(200, r.getStatusCode(), "status");
                T.eq(0, r.getBody().length, "no body");
            }
        }
    }

    private static void idleConnections() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo())) {
            Fixtures.Cfg cfg = new Fixtures.Cfg(b.address());
            cfg.clientHeadTimeoutMs = 1000;
            try (Harness h = new Harness(cfg)) {
                List<Socket> idle = new ArrayList<>();
                try {
                    for (int i = 0; i < 200; i++) {
                        Socket s = new Socket();
                        s.connect(new InetSocketAddress("127.0.0.1", h.port), 2000);
                        idle.add(s);
                    }
                    long t0 = System.nanoTime();
                    HttpMessage r = Fixtures.get(h.port, "/busy");
                    long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
                    T.eq(200, r.getStatusCode(), "normal request served");
                    T.check(ms < 3000, "served quickly, took " + ms + " ms");
                    for (Socket s : idle) {
                        s.setSoTimeout(6000);
                        InputStream in = s.getInputStream();
                        while (true) {
                            try {
                                if (in.read() < 0) {
                                    break;
                                }
                            } catch (SocketTimeoutException e) {
                                throw new AssertionError("idle connection was not closed at the head deadline");
                            }
                        }
                    }
                } finally {
                    for (Socket s : idle) {
                        Fixtures.closeQuietly(() -> s.close());
                    }
                }
            }
        }
    }

    private static void neverReadingClient() throws Exception {
        final int size = 8 * 1024 * 1024;
        try (ScriptedBackend b = new ScriptedBackend((s, req) -> {
            OutputStream out = s.getOutputStream();
            out.write(("HTTP/1.1 200 OK\r\nContent-Length: " + size + "\r\nConnection: close\r\n\r\n")
                    .getBytes(StandardCharsets.ISO_8859_1));
            out.write(new byte[size]);
            out.flush();
        })) {
            Fixtures.Cfg cfg = new Fixtures.Cfg(b.address());
            cfg.requestTimeoutMs = 1000;
            try (Harness h = new Harness(cfg); Socket client = new Socket()) {
                client.connect(new InetSocketAddress("127.0.0.1", h.port), 2000);
                client.getOutputStream().write("GET /big HTTP/1.1\r\nHost: localhost\r\n\r\n"
                        .getBytes(StandardCharsets.ISO_8859_1));
                client.getOutputStream().flush();
                Thread.sleep(3000);
                client.setSoTimeout(10_000);
                InputStream in = client.getInputStream();
                long total = 0;
                try {
                    byte[] buf = new byte[65536];
                    int n;
                    while ((n = in.read(buf)) >= 0) {
                        total += n;
                    }
                } catch (SocketTimeoutException e) {
                    throw new AssertionError("server kept the connection open for a client that never reads");
                } catch (IOException expectedReset) {
                    // the server closed the socket; a reset is an acceptable cut-off
                }
                T.check(total < size, "the response was cut off before it was complete");
            }
        }
    }

    private static void gracefulShutdown() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.slowEcho(800))) {
            Harness h = new Harness(new Fixtures.Cfg(b.address()));
            int port = h.port;
            ExecutorService ex = Executors.newSingleThreadExecutor();
            try {
                Future<HttpMessage> inFlight = ex.submit(() -> Fixtures.get(port, "/inflight"));
                T.eventually(5000, () -> b.requestCount() == 1, "request reached the backend");
                h.close();
                HttpMessage r = inFlight.get(10, TimeUnit.SECONDS);
                T.eq(200, r.getStatusCode(), "in-flight request finished");
                try (Socket s = new Socket()) {
                    s.connect(new InetSocketAddress("127.0.0.1", port), 1000);
                    throw new AssertionError("new connection was accepted after close");
                } catch (ConnectException expected) {
                    // refused, as required
                }
            } finally {
                ex.shutdownNow();
            }
        }
    }

    /**
     * The dispatcher is held in pacing by the second request, so the third waits in the WFQ. When its budget
     * runs out it must leave the queue at once and never reach the backend.
     */
    private static void queuedTimeout() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo())) {
            Fixtures.Cfg cfg = new Fixtures.Cfg(b.address());
            cfg.leakMs = 10_000;
            cfg.requestTimeoutMs = 800;
            try (Harness h = new Harness(cfg)) {
                T.eq(200, Fixtures.get(h.port, "/first").getStatusCode(), "first request served at once");
                ExecutorService ex = Executors.newFixedThreadPool(2);
                try {
                    Future<HttpMessage> second = ex.submit(() -> Fixtures.get(h.port, "/second"));
                    // No observable event marks "dispatcher took the second request"; the pacer then holds it for 10 s.
                    Thread.sleep(300);
                    Future<HttpMessage> third = ex.submit(() -> Fixtures.get(h.port, "/third"));
                    T.eventually(3000, () -> h.server.queueLength(Priority.NORMAL) == 1,
                            "third request waits in the queue");
                    T.eq(504, third.get(10, TimeUnit.SECONDS).getStatusCode(), "third request timed out");
                    T.eq(0, h.server.queueLength(Priority.NORMAL), "timed-out request left the queue at once");
                    T.eq(504, second.get(10, TimeUnit.SECONDS).getStatusCode(), "second request timed out");
                    T.eq(1, b.requestCount(), "no timed-out request was sent to the backend");
                } finally {
                    ex.shutdownNow();
                }
            }
        }
    }

    private static void closeLeavesNoThreads() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo())) {
            Harness h = new Harness(new Fixtures.Cfg(b.address()));
            Fixtures.get(h.port, "/t1");
            Fixtures.post(h.port, "/t2", "body");
            h.close();
            T.eventually(5000, () -> PoolTests.countThreads("sluice-") == 0,
                    "proxy threads still alive after close: " + PoolTests.countThreads("sluice-"));
        }
    }
}
