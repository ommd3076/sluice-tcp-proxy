package com.sluice.proxy.config;

import com.sluice.proxy.testing.T;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

public final class ConfigTests {

    private ConfigTests() {
    }

    /** A valid config whose every field is a function of v, so a mixed snapshot cannot equal any configFor(v). */
    static ConfigSnapshot configFor(long v) {
        int m = (int) (v % 1000);
        List<String> backends = new ArrayList<>();
        for (int i = 0; i < 1 + m % 5; i++) {
            backends.add("10.0.0." + (1 + i) + ":" + (9000 + i));
        }
        return new ConfigSnapshot(v,
                1 + m, 0.5 + m / 4.0, 1 + m * 9,
                1 + m * 50L,
                1 + m % 99, 1 + (m + 1) % 99, 1 + (m + 2) % 99, 1 + m * 9,
                1000L * m, m * 10, 1000L * (m + 1), 1 + m * 4,
                1 + m, 100 + m, 2000 + m, 1 + m,
                100 + m, 1 + m % 50, 1 + m % 50,
                "/p" + v,
                v % 2 == 0,
                backends);
    }

    static void deleteTree(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        try (Stream<Path> s = Files.walk(root)) {
            List<Path> all = s.sorted(Comparator.reverseOrder()).toList();
            for (Path p : all) {
                Files.delete(p);
            }
        }
    }

    public static void register() {
        T.test("config: defaults are valid and round-trip through JSON", ConfigTests::defaultsValid);
        T.test("config: validate lists every problem at once", ConfigTests::validateAllProblems);
        T.test("config: backend rules: count, port range, host shape, duplicates", ConfigTests::backendRules);
        T.test("config: healthPath rules and timeout ordering", ConfigTests::pathAndTimeouts);
        T.test("config: fromJson rejects missing, unknown and mistyped fields together", ConfigTests::fromJsonFields);
        T.test("config: a rejected update changes nothing", ConfigTests::rejectedUpdateChangesNothing);
        T.test("config: stale version gives VersionConflictException and changes nothing",
                ConfigTests::staleVersion);
        T.test("config: 50 threads with the same expected version give exactly 1 winner", 60_000,
                ConfigTests::fiftyWriters);
        T.test("config: 8 readers during 2000 updates never see mixed fields", 120_000, ConfigTests::readersNeverMix);
        T.test("config: listeners run in version order and a throwing listener does not break updates",
                ConfigTests::listeners);
    }

    private static void defaultsValid() throws Exception {
        ConfigSnapshot d = ConfigSnapshot.defaults();
        T.eq(List.of(), d.validate(), "defaults have no problems");
        T.eq(0L, d.version(), "defaults version");
        T.eq(List.of("127.0.0.1:9001", "127.0.0.1:9002", "127.0.0.1:9003"), d.backends(), "default backends");
        T.eq("/health", d.healthPath(), "default health path");
        ConfigSnapshot back = ConfigSnapshot.fromJson(0, d.toJson());
        T.eq(d, back, "defaults round trip");
        T.check(!d.toJson().contains("version"), "toJson omits the version");
    }

    private static void validateAllProblems() {
        ConfigSnapshot bad = new ConfigSnapshot(3,
                0, 0, 0,
                0,
                0, 101, 0, 0,
                -1, -1, -1, -1,
                0, 0, 0, 0,
                0, 0, 0, "health",
                false,
                List.of("127.0.0.1:9001"));
        List<String> problems = bad.validate();
        String[] expected = {
                "bucketCapacity", "bucketRefillPerSec", "maxClients", "leakIntervalMs", "weightHigh",
                "weightNormal", "weightLow", "queueCapacity", "cacheTtlMs", "cacheMaxEntries", "cacheMaxBytes",
                "cacheMaxEntryBytes", "connectTimeoutMs", "readTimeoutMs", "requestTimeoutMs",
                "clientHeadTimeoutMs", "healthIntervalMs", "healthFailures", "healthSuccesses", "healthPath",
        };
        for (String name : expected) {
            T.check(problems.stream().anyMatch(p -> p.startsWith(name)), "no problem for " + name + " in " + problems);
        }
        T.check(problems.size() >= expected.length, "expected at least " + expected.length + " problems, got "
                + problems.size() + ": " + problems);
    }

    private static void backendRules() {
        List<String> many = new ArrayList<>();
        for (int i = 0; i < 65; i++) {
            many.add("10.0.0.1:" + (1000 + i));
        }
        ConfigSnapshot tooMany = withBackends(many);
        T.check(problemsOf(tooMany).stream().anyMatch(p -> p.contains("1 to 64")), "65 backends rejected");
        T.check(!problemsOf(withBackends(List.of())).isEmpty(), "zero backends rejected");
        for (String b : List.of("127.0.0.1:0", "127.0.0.1:65536", "127.0.0.1:-1", "127.0.0.1:", ":9001",
                "127.0.0.1", "bad host:9001", "-x:9001", "127.0.0.1:99999", "127.0.0.1:+80")) {
            T.check(!problemsOf(withBackends(List.of(b))).isEmpty(), "backend accepted: " + b);
        }
        T.check(problemsOf(withBackends(List.of("[::1]:9001"))).isEmpty(), "bracketed IPv6 accepted");
        List<String> dup = problemsOf(withBackends(List.of("127.0.0.1:9001", "127.0.0.1:9001")));
        T.check(dup.stream().anyMatch(p -> p.contains("listed twice")), "duplicate backend rejected: " + dup);
    }

    private static void pathAndTimeouts() {
        T.check(!problemsOf(withPath("health")).isEmpty(), "path without leading slash");
        T.check(!problemsOf(withPath("/a b")).isEmpty(), "path with space");
        T.check(!problemsOf(withPath("/a\tb")).isEmpty(), "path with tab");
        T.check(!problemsOf(withPath("/a\u007f")).isEmpty(), "path with DEL");
        T.check(problemsOf(withPath("/health/ok?x=1")).isEmpty(), "plain path accepted");
        ConfigSnapshot d = ConfigSnapshot.defaults();
        ConfigSnapshot inverted = new ConfigSnapshot(0, d.bucketCapacity(), d.bucketRefillPerSec(), d.maxClients(),
                d.leakIntervalMs(), d.weightHigh(), d.weightNormal(), d.weightLow(), d.queueCapacity(),
                d.cacheTtlMs(), d.cacheMaxEntries(), d.cacheMaxBytes(), d.cacheMaxEntryBytes(),
                5000, 1500, 400, d.clientHeadTimeoutMs(), d.healthIntervalMs(), d.healthFailures(),
                d.healthSuccesses(), d.healthPath(), d.trustClientIdHeader(), d.backends());
        T.check(inverted.validate().stream().anyMatch(p -> p.contains("requestTimeoutMs must be at least")),
                "requestTimeoutMs below connectTimeoutMs rejected");
    }

    private static void fromJsonFields() throws Exception {
        String full = ConfigSnapshot.defaults().toJson();
        ConfigException missing = T.throwsA(ConfigException.class,
                () -> ConfigSnapshot.fromJson(1, full.replace("\"maxClients\":10000,", "")));
        T.check(missing.problems().contains("missing field: maxClients"), "missing: " + missing.problems());

        String withUnknown = full.substring(0, full.length() - 1) + ",\"surprise\":1}";
        ConfigException unknown = T.throwsA(ConfigException.class, () -> ConfigSnapshot.fromJson(1, withUnknown));
        T.check(unknown.problems().contains("unknown field: surprise"), "unknown: " + unknown.problems());

        String mistyped = full.replace("\"trustClientIdHeader\":false", "\"trustClientIdHeader\":\"yes\"")
                .replace("\"readTimeoutMs\":1500", "\"readTimeoutMs\":1.5");
        ConfigException types = T.throwsA(ConfigException.class, () -> ConfigSnapshot.fromJson(1, mistyped));
        T.check(types.problems().size() == 2, "both type errors reported: " + types.problems());

        T.throwsA(ConfigException.class, () -> ConfigSnapshot.fromJson(1, "[]"));
        T.throwsA(ConfigException.class, () -> ConfigSnapshot.fromJson(1, full.replace("}", ",}")));
        T.throwsA(ConfigException.class, () -> ConfigSnapshot.fromJson(1, full.replace("\"maxClients\":10000",
                "\"maxClients\":10000,\"maxClients\":1")));
    }

    private static void rejectedUpdateChangesNothing() throws Exception {
        try (ConfigStore store = ConfigStore.inMemory(configFor(0))) {
            String invalid = configFor(1).toJson().replaceFirst("\"bucketCapacity\":[^,]*", "\"bucketCapacity\":0");
            ConfigException e = T.throwsA(ConfigException.class, () -> store.update(0, invalid));
            T.check(e.problems().stream().anyMatch(p -> p.startsWith("bucketCapacity")), "problem reported");
            T.eq(configFor(0), store.current(), "current unchanged after rejection");
            T.eq(configFor(1), store.update(0, configFor(1).toJson()), "valid update still works after a rejection");
        }
    }

    private static void staleVersion() throws Exception {
        try (ConfigStore store = ConfigStore.inMemory(configFor(0))) {
            store.update(0, configFor(1).toJson());
            VersionConflictException e = T.throwsA(VersionConflictException.class,
                    () -> store.update(0, configFor(2).toJson()));
            T.eq(0L, e.expectedVersion(), "expected");
            T.eq(1L, e.actualVersion(), "actual");
            T.eq(configFor(1), store.current(), "current unchanged after conflict");
        }
    }

    private static void fiftyWriters() throws Exception {
        try (ConfigStore store = ConfigStore.inMemory(configFor(0))) {
            int n = 50;
            CountDownLatch go = new CountDownLatch(1);
            AtomicInteger wins = new AtomicInteger();
            AtomicInteger conflicts = new AtomicInteger();
            AtomicReference<Throwable> other = new AtomicReference<>();
            List<Thread> threads = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                String json = configFor(1000 + i).toJson();
                Thread t = new Thread(() -> {
                    try {
                        go.await();
                        store.update(0, json);
                        wins.incrementAndGet();
                    } catch (VersionConflictException e) {
                        conflicts.incrementAndGet();
                    } catch (Throwable e) {
                        other.compareAndSet(null, e);
                    }
                });
                threads.add(t);
                t.start();
            }
            go.countDown();
            for (Thread t : threads) {
                t.join();
            }
            T.check(other.get() == null, "unexpected " + other.get());
            T.eq(1, wins.get(), "winners");
            T.eq(n - 1, conflicts.get(), "conflicts");
            T.eq(1L, store.current().version(), "version after the race");
        }
    }

    private static void readersNeverMix() throws Exception {
        try (ConfigStore store = ConfigStore.inMemory(configFor(0))) {
            int updates = 2000;
            int readers = 8;
            AtomicBoolean done = new AtomicBoolean();
            AtomicLong reads = new AtomicLong();
            AtomicReference<String> mixed = new AtomicReference<>();
            List<Thread> threads = new ArrayList<>();
            for (int r = 0; r < readers; r++) {
                Thread t = new Thread(() -> {
                    while (!done.get()) {
                        ConfigSnapshot s = store.current();
                        reads.incrementAndGet();
                        if (!configFor(s.version()).equals(s)) {
                            mixed.compareAndSet(null, "version " + s.version() + " mixed: " + s);
                        }
                    }
                });
                threads.add(t);
                t.start();
            }
            for (int v = 1; v <= updates; v++) {
                store.update(v - 1, configFor(v).toJson());
            }
            done.set(true);
            for (Thread t : threads) {
                t.join();
            }
            T.check(mixed.get() == null, String.valueOf(mixed.get()));
            T.check(reads.get() > 0, "readers ran");
            T.eq((long) updates, store.current().version(), "final version");
        }
    }

    private static void listeners() throws Exception {
        try (ConfigStore store = ConfigStore.inMemory(configFor(0))) {
            List<Long> seen = new ArrayList<>();
            store.onChange(s -> {
                throw new IllegalStateException("listener bug");
            });
            store.onChange(s -> seen.add(s.version()));
            for (long v = 1; v <= 5; v++) {
                T.eq(v, store.update(v - 1, configFor(v).toJson()).version(), "update still succeeds");
            }
            T.eq(List.of(1L, 2L, 3L, 4L, 5L), seen, "listener saw every version in order");
        }
    }

    private static ConfigSnapshot withBackends(List<String> backends) {
        ConfigSnapshot d = ConfigSnapshot.defaults();
        return new ConfigSnapshot(0, d.bucketCapacity(), d.bucketRefillPerSec(), d.maxClients(),
                d.leakIntervalMs(), d.weightHigh(), d.weightNormal(), d.weightLow(), d.queueCapacity(),
                d.cacheTtlMs(), d.cacheMaxEntries(), d.cacheMaxBytes(), d.cacheMaxEntryBytes(),
                d.connectTimeoutMs(), d.readTimeoutMs(), d.requestTimeoutMs(), d.clientHeadTimeoutMs(),
                d.healthIntervalMs(), d.healthFailures(), d.healthSuccesses(), d.healthPath(),
                d.trustClientIdHeader(), backends);
    }

    private static ConfigSnapshot withPath(String path) {
        ConfigSnapshot d = ConfigSnapshot.defaults();
        return new ConfigSnapshot(0, d.bucketCapacity(), d.bucketRefillPerSec(), d.maxClients(),
                d.leakIntervalMs(), d.weightHigh(), d.weightNormal(), d.weightLow(), d.queueCapacity(),
                d.cacheTtlMs(), d.cacheMaxEntries(), d.cacheMaxBytes(), d.cacheMaxEntryBytes(),
                d.connectTimeoutMs(), d.readTimeoutMs(), d.requestTimeoutMs(), d.clientHeadTimeoutMs(),
                d.healthIntervalMs(), d.healthFailures(), d.healthSuccesses(), path,
                d.trustClientIdHeader(), d.backends());
    }

    private static List<String> problemsOf(ConfigSnapshot s) {
        return s.validate();
    }
}
