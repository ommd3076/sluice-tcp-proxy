package com.sluice.proxy.core;

import com.sluice.proxy.backend.Fixtures;
import com.sluice.proxy.backend.ScriptedBackend;
import com.sluice.proxy.config.ConfigSnapshot;
import com.sluice.proxy.protocol.HttpMessage;
import com.sluice.proxy.testing.T;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** The ACID rows of the plan, end to end through HTTP. */
public final class AcidTests {

    private static final Pattern BANNER = Pattern.compile("TCP port (\\d+).*admin on 127\\.0\\.0\\.1:(\\d+)");

    private AcidTests() {
    }

    public static void register() {
        T.test("acid: 50 parallel PUTs with one If-Match give exactly one 200 and 49 409", AcidTests::isolation);
        T.test("acid: an invalid PUT changes nothing", AcidTests::atomicity);
        T.test("acid: a killed child JVM keeps every acknowledged version and never mixed content",
                180_000, AcidTests::durability);
        T.test("acid: requests during 500 config swaps never fail", 120_000, AcidTests::swaps);
    }

    private static String configJson(long version) {
        Fixtures.Cfg c = new Fixtures.Cfg("127.0.0.1:9001");
        c.capacity = 10 + (version % 900);
        return c.build().toJson();
    }

    private static void isolation() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo());
                AdminTests.Stack s = new AdminTests.Stack(new Fixtures.Cfg(b.address()), b)) {
            ExecutorService ex = Executors.newFixedThreadPool(50);
            CountDownLatch go = new CountDownLatch(1);
            List<Future<Integer>> results = new ArrayList<>();
            for (int i = 0; i < 50; i++) {
                String json = configJson(100 + i);
                results.add(ex.submit(() -> {
                    go.await();
                    return AdminTests.admin(s.adminPort(), "PUT", "/config", "127.0.0.1", AdminTests.TOKEN,
                            "\"0\"", json).getStatusCode();
                }));
            }
            go.countDown();
            int ok = 0;
            int conflict = 0;
            for (Future<Integer> f : results) {
                int status = f.get(30, TimeUnit.SECONDS);
                if (status == 200) {
                    ok++;
                } else if (status == 409) {
                    conflict++;
                }
            }
            ex.shutdownNow();
            T.eq(1, ok, "successes");
            T.eq(49, conflict, "conflicts");
        }
    }

    private static void atomicity() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.echo());
                AdminTests.Stack s = new AdminTests.Stack(new Fixtures.Cfg(b.address()), b)) {
            HttpMessage before = AdminTests.admin(s.adminPort(), "GET", "/config", "127.0.0.1", AdminTests.TOKEN,
                    null, null);
            Fixtures.Cfg bad = new Fixtures.Cfg(b.address());
            bad.capacity = 0;
            HttpMessage put = AdminTests.admin(s.adminPort(), "PUT", "/config", "127.0.0.1", AdminTests.TOKEN,
                    "\"0\"", bad.build().toJson());
            T.eq(400, put.getStatusCode(), "invalid PUT rejected");
            HttpMessage after = AdminTests.admin(s.adminPort(), "GET", "/config", "127.0.0.1", AdminTests.TOKEN,
                    null, null);
            T.eq(before.getHeader("ETag"), after.getHeader("ETag"), "version unchanged");
            T.eq(before.getBodyAsString(), after.getBodyAsString(), "content unchanged");
        }
    }

    private static void swaps() throws Exception {
        try (ScriptedBackend b = new ScriptedBackend(ScriptedBackend.respondWith(200, "ok"));
                AdminTests.Stack s = new AdminTests.Stack(new Fixtures.Cfg(b.address()), b)) {
            AtomicBoolean done = new AtomicBoolean();
            AtomicInteger bad = new AtomicInteger();
            AtomicInteger total = new AtomicInteger();
            ExecutorService clients = Executors.newFixedThreadPool(4);
            for (int t = 0; t < 4; t++) {
                int id = t;
                clients.submit(() -> {
                    int n = 0;
                    while (!done.get()) {
                        try {
                            HttpMessage r = Fixtures.get(s.proxy.port(), "/swap-" + id + "-" + (n++));
                            total.incrementAndGet();
                            if (r.getStatusCode() != 200 || !"ok".equals(r.getBodyAsString())) {
                                bad.incrementAndGet();
                            }
                        } catch (IOException e) {
                            bad.incrementAndGet();
                        }
                    }
                });
            }
            long version = 0;
            for (int i = 0; i < 500; i++) {
                Fixtures.Cfg c = new Fixtures.Cfg(b.address());
                c.capacity = (i % 2 == 0) ? 5000 : 6000;
                c.cacheTtlMs = (i % 2 == 0) ? 15_000 : 30_000;
                HttpMessage r = AdminTests.admin(s.adminPort(), "PUT", "/config", "127.0.0.1", AdminTests.TOKEN,
                        "\"" + version + "\"", c.build().toJson());
                T.eq(200, r.getStatusCode(), "swap " + i + " accepted");
                version = Long.parseLong(r.getHeader("ETag").replace("\"", ""));
            }
            done.set(true);
            clients.shutdown();
            T.check(clients.awaitTermination(30, TimeUnit.SECONDS), "clients finished");
            T.check(total.get() > 0, "requests were made during the swaps");
            T.eq(0, bad.get(), "failed or wrong answers out of " + total.get());
            T.eq(0L, s.proxy.listenerFailures(), "no listener failed");
        }
    }

    /** A child JVM running the real main() with a journal, killed with destroyForcibly. */
    private static void durability() throws Exception {
        Path dir = Files.createTempDirectory("sluice-acid");
        Path journal = dir.resolve("config.journal");
        Path token = dir.resolve("admin.token");
        Files.writeString(token, AdminTests.TOKEN + "\n", StandardCharsets.UTF_8);
        List<Child> started = new ArrayList<>();
        try {
            long lastAcked = 0;
            Map<Long, String> sent = new ConcurrentHashMap<>();
            int[] killAfter = {6, 14, 30};
            for (int round = 0; round <= killAfter.length; round++) {
                Child child = Child.start(journal, token);
                started.add(child);
                HttpMessage got = AdminTests.admin(child.adminPort, "GET", "/config", "127.0.0.1",
                        AdminTests.TOKEN, null, null);
                T.eq(200, got.getStatusCode(), "GET after restart " + round);
                long v = Long.parseLong(got.getHeader("ETag").replace("\"", ""));
                T.check(v >= lastAcked && v <= lastAcked + 1,
                        "round " + round + ": version " + v + " must be the last acknowledged " + lastAcked
                                + " or one later");
                if (v > 0) {
                    String expected = ConfigSnapshot.fromJson(v, sent.get(v)).toJson();
                    T.eq(expected, got.getBodyAsString(), "round " + round + ": content matches version " + v);
                }
                if (round == killAfter.length) {
                    break;
                }
                lastAcked = v;
                AtomicLong acked = new AtomicLong(v);
                AtomicBoolean stop = new AtomicBoolean();
                long start = v;
                Thread writer = new Thread(() -> {
                    long cur = start;
                    while (!stop.get()) {
                        long next = cur + 1;
                        String json = configJson(next);
                        sent.put(next, json);
                        try {
                            HttpMessage r = AdminTests.admin(child.adminPort, "PUT", "/config", "127.0.0.1",
                                    AdminTests.TOKEN, "\"" + cur + "\"", json);
                            if (r.getStatusCode() != 200) {
                                return;
                            }
                            cur = Long.parseLong(r.getHeader("ETag").replace("\"", ""));
                            acked.set(cur);
                        } catch (IOException e) {
                            return;
                        }
                    }
                }, "acid-writer");
                writer.setDaemon(true);
                writer.start();
                long target = v + killAfter[round];
                T.eventually(60_000, () -> acked.get() >= target, "writer reached " + target);
                child.kill();
                stop.set(true);
                writer.join(10_000);
                lastAcked = acked.get();
            }
            T.check(lastAcked > 0, "some versions were acknowledged across the kills");
        } finally {
            for (Child c : started) {
                c.kill();
            }
            deleteQuietly(journal);
            deleteQuietly(token);
            deleteQuietly(dir);
        }
    }

    private static void deleteQuietly(Path p) {
        try {
            Files.deleteIfExists(p);
        } catch (IOException ignored) {
            // temp file left behind is harmless
        }
    }

    /** A child proxy process. Its output is drained on a thread so it never blocks on a full pipe. */
    static final class Child {
        final Process process;
        final int proxyPort;
        final int adminPort;

        private Child(Process process, int proxyPort, int adminPort) {
            this.process = process;
            this.proxyPort = proxyPort;
            this.adminPort = adminPort;
        }

        static Child start(Path journal, Path token) throws Exception {
            String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
            String cp = String.join(File.pathSeparator,
                    absolute(System.getProperty("java.class.path").split(File.pathSeparator)));
            ProcessBuilder pb = new ProcessBuilder(java, "-Dsluice.port=0", "-Dsluice.admin.port=0",
                    "-Dsluice.config.journal=" + journal.toAbsolutePath(),
                    "-Dsluice.admin.tokenFile=" + token.toAbsolutePath(), "-cp", cp,
                    "com.sluice.proxy.core.ReverseProxyServer");
            pb.redirectErrorStream(true);
            Process p = pb.start();
            BlockingQueue<String> lines = new LinkedBlockingQueue<>();
            Thread reader = new Thread(() -> {
                try (BufferedReader r = new BufferedReader(new InputStreamReader(p.getInputStream(),
                        StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = r.readLine()) != null) {
                        lines.add(line);
                    }
                } catch (IOException ignored) {
                    // the process ended
                }
            }, "acid-child-output");
            reader.setDaemon(true);
            reader.start();
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (System.nanoTime() < end) {
                String line = lines.poll(500, TimeUnit.MILLISECONDS);
                if (line == null) {
                    continue;
                }
                Matcher m = BANNER.matcher(line);
                if (m.find()) {
                    return new Child(p, Integer.parseInt(m.group(1)), Integer.parseInt(m.group(2)));
                }
            }
            p.destroyForcibly();
            throw new IOException("child proxy did not start");
        }

        void kill() throws InterruptedException {
            process.destroyForcibly();
            process.waitFor(30, TimeUnit.SECONDS);
        }

        private static String[] absolute(String[] entries) {
            String[] out = new String[entries.length];
            for (int i = 0; i < entries.length; i++) {
                out[i] = new File(entries[i]).getAbsolutePath();
            }
            return out;
        }
    }
}
