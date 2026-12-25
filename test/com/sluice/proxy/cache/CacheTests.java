package com.sluice.proxy.cache;

import com.sluice.proxy.cache.HttpWebCache.Loader;
import com.sluice.proxy.cache.HttpWebCache.Result;
import com.sluice.proxy.cache.HttpWebCache.Status;
import com.sluice.proxy.protocol.HttpMessage;
import com.sluice.proxy.testing.T;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

public final class CacheTests {

    private static final long MS = 1_000_000L;
    private static final long SEC = 1_000_000_000L;
    private static final long TTL_MS = 60_000L;

    private CacheTests() {
    }

    /** One row of the storage rules table. */
    private record Row(String expect, int status, String requestHeaders, String[] responseHeaders) {
    }

    private static Row row(String expect, int status, String requestHeaders, String... responseHeaders) {
        return new Row(expect, status, requestHeaders, responseHeaders);
    }

    public static void register() {
        T.test("cache: storage rules table (request headers, response headers, status, stored or not)", () -> {
            List<Row> rows = List.of(
                    row("stored", 200, "", "Cache-Control: max-age=60"),
                    row("stored", 200, ""),
                    row("not", 404, "", "Cache-Control: max-age=60"),
                    row("not", 200, "", "Set-Cookie: a=1", "Cache-Control: max-age=60"),
                    row("not", 200, "", "Cache-Control: no-store"),
                    row("not", 200, "", "Cache-Control: private, max-age=60"),
                    row("not", 200, "", "Cache-Control: no-cache"),
                    row("not", 200, "", "Cache-Control: max-age=0"),
                    row("not", 200, "", "Cache-Control: max-age=abc"),
                    row("stored", 200, "", "Cache-Control: MAX-AGE=30"),
                    row("stored", 200, "", "Cache-Control: max-age=\"30\""),
                    row("not", 200, "", "Cache-Control: max-age=30, s-maxage=0"),
                    row("stored", 200, "", "Cache-Control: s-maxage=5, max-age=0"),
                    row("not", 200, "", "Cache-Control: max-age=30, max-age=abc"),
                    row("stored", 200, "", "Cache-Control: foo=\"a,no-store\", max-age=30"),
                    row("not", 200, "", "Cache-Control: max-age=\"30"),
                    row("not", 200, "", "Cache-Control: max-age=30", "Vary: *"),
                    row("stored", 200, "", "Cache-Control: max-age=30", "Vary: Accept-Encoding"),
                    row("not", 200, "", "Cache-Control: max-age=30", "Age: 100"),
                    row("not", 200, "", "Cache-Control: max-age=30", "Age: abc"),
                    row("stored", 200, "", "Cache-Control: max-age=30", "Age: 10"),
                    row("not", 200, "", "Cache-Control: max-age=\"30, no-cache\""),
                    row("bypass", 200, "Cache-Control: no-cache", "Cache-Control: max-age=30"),
                    row("bypass", 200, "Authorization: Bearer abc", "Cache-Control: max-age=30"),
                    row("bypass", 200, "Cookie: a=1", "Cache-Control: max-age=30"),
                    row("bypass", 200, "Pragma: no-cache", "Cache-Control: max-age=30"),
                    row("stored", 200, "", "Cache-Control: must-revalidate, max-age=30"),
                    row("not", 200, "", "Cache-Control: max-age=30, private"),
                    row("not", 200, "", "Cache-Control: max-age=30, no-cache=\"Set-Cookie\""),
                    row("not", 200, "", "Cache-Control: max-age=30, s-maxage=\"abc\""),
                    row("stored", 200, "", "Cache-Control: max-age=9999999999999999999999"));
            int index = 0;
            for (Row r : rows) {
                index++;
                String label = "row " + index + " (" + r.expect() + ", " + r.status() + ", "
                        + String.join(" | ", r.responseHeaders()) + ")";
                AtomicLong clock = new AtomicLong(0);
                HttpWebCache cache = newCache(clock);
                AtomicInteger calls = new AtomicInteger();
                Loader origin = origin(calls, () -> response(r.status(), "body", r.responseHeaders()));
                HttpMessage req = request(r.requestHeaders());
                Result first = cache.fetch(req, origin, 5_000);
                Result second = cache.fetch(req, origin, 5_000);
                switch (r.expect()) {
                    case "stored" -> {
                        T.eq(Status.HIT, second.status(), label + " second fetch");
                        T.eq(1, calls.get(), label + " backend calls");
                    }
                    case "not" -> {
                        T.eq(Status.MISS, second.status(), label + " second fetch");
                        T.eq(2, calls.get(), label + " backend calls");
                    }
                    default -> {
                        T.eq(Status.BYPASS, first.status(), label + " first fetch");
                        T.eq(Status.BYPASS, second.status(), label + " second fetch");
                        T.eq(2, calls.get(), label + " backend calls");
                    }
                }
            }
        });

        T.test("cache: TTL expires exactly at the configured time", () -> {
            AtomicLong clock = new AtomicLong(0);
            HttpWebCache cache = new HttpWebCache(1000, 10, 1 << 20, 1 << 16, clock::get);
            AtomicInteger calls = new AtomicInteger();
            Loader origin = origin(calls, () -> response(200, "x"));
            HttpMessage req = request("");
            T.eq(Status.MISS, cache.fetch(req, origin, 5_000).status(), "first fetch");
            clock.set(999 * MS);
            T.eq(Status.HIT, cache.fetch(req, origin, 5_000).status(), "999 ms later is fresh");
            clock.set(1000 * MS);
            T.eq(Status.MISS, cache.fetch(req, origin, 5_000).status(), "1000 ms later has expired");
            T.eq(2, calls.get(), "backend calls");
            T.eq(1L, cache.getHits(), "hits");
            T.eq(2L, cache.getMisses(), "misses");
        });

        T.test("cache: max-age shortens the TTL, and the TTL caps a larger max-age", () -> {
            AtomicLong clock = new AtomicLong(0);
            HttpWebCache cache = newCache(clock);
            AtomicInteger calls = new AtomicInteger();
            Loader origin = origin(calls, () -> response(200, "x", "Cache-Control: max-age=2"));
            HttpMessage req = request("");
            cache.fetch(req, origin, 5_000);
            clock.set(1999 * MS);
            T.eq(Status.HIT, cache.fetch(req, origin, 5_000).status(), "1.999 s is inside max-age=2");
            clock.set(2 * SEC);
            T.eq(Status.MISS, cache.fetch(req, origin, 5_000).status(), "2 s is outside max-age=2");

            HttpWebCache shortTtl = new HttpWebCache(1000, 10, 1 << 20, 1 << 16, clock::get);
            AtomicInteger calls2 = new AtomicInteger();
            Loader longAge = origin(calls2, () -> response(200, "y", "Cache-Control: max-age=60"));
            clock.set(0);
            shortTtl.fetch(req, longAge, 5_000);
            clock.set(1000 * MS);
            T.eq(Status.MISS, shortTtl.fetch(req, longAge, 5_000).status(), "the configured 1 s TTL still applies");
        });

        T.test("cache: Age is subtracted from the remaining lifetime", () -> {
            AtomicLong clock = new AtomicLong(0);
            HttpWebCache cache = newCache(clock);
            AtomicInteger calls = new AtomicInteger();
            Loader origin = origin(calls, () -> response(200, "x", "Cache-Control: max-age=10", "Age: 7"));
            HttpMessage req = request("");
            cache.fetch(req, origin, 5_000);
            clock.set(2900 * MS);
            T.eq(Status.HIT, cache.fetch(req, origin, 5_000).status(), "2.9 s: 3 s remain after Age 7");
            clock.set(3000 * MS);
            T.eq(Status.MISS, cache.fetch(req, origin, 5_000).status(), "3 s: nothing remains");
        });

        T.test("cache: Vary keeps one variant per value of each named request header", () -> {
            AtomicLong clock = new AtomicLong(0);
            HttpWebCache cache = newCache(clock);
            AtomicInteger calls = new AtomicInteger();
            HttpMessage gzip = request("Accept-Encoding: gzip");
            HttpMessage identity = request("Accept-Encoding: identity");
            HttpMessage none = request("");
            Result a = cache.fetch(gzip, variantOrigin(calls, "gzip"), 5_000);
            Result b = cache.fetch(identity, variantOrigin(calls, "identity"), 5_000);
            T.eq("body-gzip", a.response().getBodyAsString(), "gzip variant");
            T.eq("body-identity", b.response().getBodyAsString(), "identity variant");
            Result a2 = cache.fetch(gzip, variantOrigin(calls, "never"), 5_000);
            Result b2 = cache.fetch(identity, variantOrigin(calls, "never"), 5_000);
            T.eq(Status.HIT, a2.status(), "gzip variant is found again");
            T.eq("body-gzip", a2.response().getBodyAsString(), "and is the gzip body");
            T.eq("body-identity", b2.response().getBodyAsString(), "and the identity body is kept apart");
            T.eq(2, calls.get(), "two backend calls so far");
            Result c = cache.fetch(none, variantOrigin(calls, ""), 5_000);
            T.eq(Status.MISS, c.status(), "a request without the header is a third variant");
            T.eq(3, calls.get(), "three backend calls");
        });

        T.test("cache: Vary names are case-insensitive and every named header counts", () -> {
            AtomicLong clock = new AtomicLong(0);
            HttpWebCache cache = newCache(clock);
            AtomicInteger calls = new AtomicInteger();
            Loader origin = origin(calls, () -> response(200, "x", "Vary: Accept-Language, accept-encoding",
                    "Cache-Control: max-age=60"));
            T.eq(Status.MISS, cache.fetch(request("Accept-Language: en|Accept-Encoding: gzip"), origin, 5_000).status(), "en gzip");
            T.eq(Status.MISS, cache.fetch(request("Accept-Language: fr|Accept-Encoding: gzip"), origin, 5_000).status(), "fr gzip");
            T.eq(Status.HIT, cache.fetch(request("ACCEPT-ENCODING: gzip|accept-language: en"), origin, 5_000).status(),
                    "en gzip again, with the header names in other cases");
            T.eq(2, calls.get(), "backend calls");
        });

        T.test("cache: Vary: * is never stored", () -> {
            AtomicLong clock = new AtomicLong(0);
            HttpWebCache cache = newCache(clock);
            AtomicInteger calls = new AtomicInteger();
            Loader origin = origin(calls, () -> response(200, "x", "Vary: *", "Cache-Control: max-age=60"));
            HttpMessage req = request("");
            T.eq(Status.MISS, cache.fetch(req, origin, 5_000).status(), "first");
            T.eq(Status.MISS, cache.fetch(req, origin, 5_000).status(), "second");
            T.eq(2, calls.get(), "both reached the backend");
            T.eq(0, cache.size(), "nothing stored");
        });

        T.test("cache: HEAD is answered from a stored GET and never fills the cache", () -> {
            AtomicLong clock = new AtomicLong(0);
            HttpWebCache cache = newCache(clock);
            AtomicInteger calls = new AtomicInteger();
            Loader origin = origin(calls, () -> response(200, "x", "Cache-Control: max-age=60"));
            T.eq(Status.MISS, cache.fetch(method("HEAD"), origin, 5_000).status(), "HEAD on empty cache");
            T.eq(Status.MISS, cache.fetch(request(""), origin, 5_000).status(), "GET after HEAD is still a miss");
            T.eq(Status.HIT, cache.fetch(method("HEAD"), origin, 5_000).status(), "HEAD now answered from the GET");
            T.eq(2, calls.get(), "backend calls: HEAD, GET");
        });

        T.test("cache: host is case-insensitive and target is case-sensitive", () -> {
            AtomicLong clock = new AtomicLong(0);
            HttpWebCache cache = newCache(clock);
            AtomicInteger calls = new AtomicInteger();
            Loader origin = origin(calls, () -> response(200, "x", "Cache-Control: max-age=60"));
            T.eq(Status.MISS, cache.fetch(hostRequest("Example.COM", "/a"), origin, 5_000).status(), "first");
            T.eq(Status.HIT, cache.fetch(hostRequest("example.com", "/a"), origin, 5_000).status(), "host differs only by case");
            T.eq(Status.MISS, cache.fetch(hostRequest("example.com", "/A"), origin, 5_000).status(), "target differs by case");
        });

        T.test("cache: POST and other methods bypass the cache entirely", () -> {
            AtomicLong clock = new AtomicLong(0);
            HttpWebCache cache = newCache(clock);
            AtomicInteger calls = new AtomicInteger();
            Loader origin = origin(calls, () -> response(200, "x", "Cache-Control: max-age=60"));
            T.eq(Status.BYPASS, cache.fetch(method("POST"), origin, 5_000).status(), "POST");
            T.eq(Status.BYPASS, cache.fetch(method("POST"), origin, 5_000).status(), "POST again");
            T.eq(2, calls.get(), "both reached the backend");
            T.eq(0, cache.size(), "nothing stored");
        });

        T.test("cache: a write drops the stored copy, and a read already running does not restore it", () -> {
            HttpWebCache cache = newCache(new AtomicLong(0));
            AtomicInteger calls = new AtomicInteger();
            Loader origin = origin(calls, () -> response(200, "body", "Cache-Control: max-age=60"));
            HttpMessage put = requestLine("PUT", "/item", "a.test", "");
            HttpMessage get = requestLine("GET", "/item", "a.test", "");
            HttpMessage other = requestLine("GET", "/item2", "a.test", "");
            cache.fetch(get, origin, 5_000);
            cache.fetch(other, origin, 5_000);
            cache.fetch(put, () -> response(204, ""), 5_000);
            T.eq(1, cache.size(), "only the written target is dropped");
            T.eq(Status.HIT, cache.fetch(other, origin, 5_000).status(), "a target with the same prefix stays");

            cache.fetch(get, () -> {
                cache.fetch(put, () -> response(204, ""), 5_000);
                return response(200, "old", "Cache-Control: max-age=60");
            }, 5_000);
            Result after = cache.fetch(get, origin, 5_000);
            T.eq(Status.MISS, after.status(), "the answer read before the write is not stored");
            T.eq("body", after.response().getBodyAsString(), "fresh body");
        });

        T.test("cache: LRU by entry count evicts the least recently used", () -> {
            AtomicLong clock = new AtomicLong(0);
            HttpWebCache cache = new HttpWebCache(TTL_MS, 2, 1 << 20, 1 << 16, clock::get);
            AtomicInteger calls = new AtomicInteger();
            Loader origin = origin(calls, () -> response(200, "x", "Cache-Control: max-age=60"));
            cache.fetch(target("/a"), origin, 5_000);
            cache.fetch(target("/b"), origin, 5_000);
            T.eq(Status.HIT, cache.fetch(target("/a"), origin, 5_000).status(), "a is touched");
            cache.fetch(target("/c"), origin, 5_000);
            T.eq(2, cache.size(), "bounded by entries");
            T.eq(Status.HIT, cache.fetch(target("/a"), origin, 5_000).status(), "a survived");
            T.eq(Status.MISS, cache.fetch(target("/b"), origin, 5_000).status(), "b was the least recently used");
        });

        T.test("cache: LRU by bytes evicts until the total fits", () -> {
            AtomicLong clock = new AtomicLong(0);
            String body = "x".repeat(1000);
            Loader origin = () -> response(200, body, "Cache-Control: max-age=60");
            HttpWebCache probe = newCache(clock);
            probe.fetch(target("/p"), origin, 5_000);
            long one = probe.bytes();
            T.check(one > 1000, "an entry is charged for its body and headers");
            HttpWebCache cache = new HttpWebCache(TTL_MS, 100, 2 * one + 1, (int) (2 * one), clock::get);
            cache.fetch(target("/a"), origin, 5_000);
            cache.fetch(target("/b"), origin, 5_000);
            cache.fetch(target("/c"), origin, 5_000);
            T.eq(2, cache.size(), "two entries fit");
            T.check(cache.bytes() <= 2 * one + 1, "total bytes within the limit");
            T.eq(Status.MISS, cache.fetch(target("/a"), origin, 5_000).status(), "a was evicted by bytes");
        });

        T.test("cache: an entry larger than maxEntryBytes is not stored", () -> {
            AtomicLong clock = new AtomicLong(0);
            HttpWebCache cache = new HttpWebCache(TTL_MS, 10, 1 << 20, 500, clock::get);
            AtomicInteger calls = new AtomicInteger();
            Loader origin = origin(calls, () -> response(200, "y".repeat(1000), "Cache-Control: max-age=60"));
            T.eq(Status.MISS, cache.fetch(request(""), origin, 5_000).status(), "first");
            T.eq(Status.MISS, cache.fetch(request(""), origin, 5_000).status(), "second");
            T.eq(2, calls.get(), "both reached the backend");
            T.eq(0, cache.size(), "nothing stored");
        });

        T.test("cache: a returned response is a private copy", () -> {
            AtomicLong clock = new AtomicLong(0);
            HttpWebCache cache = newCache(clock);
            AtomicInteger calls = new AtomicInteger();
            Loader origin = origin(calls, () -> response(200, "body", "Cache-Control: max-age=60"));
            HttpMessage req = request("");
            Result first = cache.fetch(req, origin, 5_000);
            first.response().setHeader("X-Injected", "1");
            first.response().removeHeader("Cache-Control");
            first.response().getBody()[0] = 'Z';
            Result second = cache.fetch(req, origin, 5_000);
            T.eq(Status.HIT, second.status(), "still a hit");
            T.eq(null, second.response().getHeader("X-Injected"), "header change did not reach the cache");
            T.eq("max-age=60", second.response().getHeader("Cache-Control"), "removed header is still there");
            T.eq("body", second.response().getBodyAsString(), "body change did not reach the cache");
            T.eq(1, calls.get(), "still one backend call");
        });

        T.test("cache: 50 parallel misses make one backend call", () -> {
            AtomicLong clock = new AtomicLong(0);
            HttpWebCache cache = newCache(clock);
            AtomicInteger calls = new AtomicInteger();
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            Loader loader = () -> {
                calls.incrementAndGet();
                entered.countDown();
                release.await();
                return response(200, "one", "Cache-Control: max-age=60");
            };
            HttpMessage req = request("");
            ConcurrentLinkedQueue<Result> results = new ConcurrentLinkedQueue<>();
            ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
            List<Thread> threads = new ArrayList<>();
            threads.add(spawn(cache, req, loader, 10_000, results, errors));
            T.check(entered.await(5, TimeUnit.SECONDS), "leader reached the backend");
            for (int i = 0; i < 49; i++) {
                threads.add(spawn(cache, req, loader, 10_000, results, errors));
            }
            T.eventually(5_000, () -> cache.waiters() == 49, "49 callers wait behind the leader");
            release.countDown();
            joinAll(threads);
            T.eq(List.of(), new ArrayList<>(errors), "no errors");
            T.eq(1, calls.get(), "exactly one backend call");
            T.eq(1, count(results, Status.MISS), "one MISS");
            T.eq(49, count(results, Status.SHARED), "49 SHARED");
            for (Result r : results) {
                T.eq("one", r.response().getBodyAsString(), "every caller gets the body");
            }
        });

        T.test("cache: leader failure releases every waiter and each is served by its own load", () -> {
            AtomicLong clock = new AtomicLong(0);
            HttpWebCache cache = newCache(clock);
            AtomicInteger calls = new AtomicInteger();
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            Loader loader = () -> {
                if (calls.incrementAndGet() == 1) {
                    entered.countDown();
                    release.await();
                    throw new IOException("boom");
                }
                return response(200, "ok", "Cache-Control: max-age=60");
            };
            HttpMessage req = request("");
            ConcurrentLinkedQueue<Result> results = new ConcurrentLinkedQueue<>();
            ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
            List<Thread> threads = new ArrayList<>();
            threads.add(spawn(cache, req, loader, 10_000, results, errors));
            T.check(entered.await(5, TimeUnit.SECONDS), "leader reached the backend");
            for (int i = 0; i < 20; i++) {
                threads.add(spawn(cache, req, loader, 10_000, results, errors));
            }
            T.eventually(5_000, () -> cache.waiters() == 20, "20 callers wait behind the leader");
            release.countDown();
            joinAll(threads);
            T.eq(1, errors.size(), "only the leader failed");
            T.check(errors.peek() instanceof IOException, "the leader's own failure");
            T.eq(20, results.size(), "every waiter returned");
            T.eq(20, count(results, Status.MISS), "each waiter loaded for itself");
            for (Result r : results) {
                T.eq("ok", r.response().getBodyAsString(), "each waiter got a correct body");
            }
            T.eq(21, calls.get(), "leader plus one call per waiter");
        });

        T.test("cache: an interrupted leader releases its waiters", () -> {
            AtomicLong clock = new AtomicLong(0);
            HttpWebCache cache = newCache(clock);
            AtomicInteger calls = new AtomicInteger();
            CountDownLatch entered = new CountDownLatch(1);
            Loader loader = () -> {
                if (calls.incrementAndGet() == 1) {
                    entered.countDown();
                    new CountDownLatch(1).await();
                }
                return response(200, "ok", "Cache-Control: max-age=60");
            };
            HttpMessage req = request("");
            ConcurrentLinkedQueue<Result> results = new ConcurrentLinkedQueue<>();
            ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
            Thread leader = spawn(cache, req, loader, 10_000, results, errors);
            T.check(entered.await(5, TimeUnit.SECONDS), "leader reached the backend");
            List<Thread> threads = new ArrayList<>();
            threads.add(leader);
            for (int i = 0; i < 5; i++) {
                threads.add(spawn(cache, req, loader, 10_000, results, errors));
            }
            T.eventually(5_000, () -> cache.waiters() == 5, "5 callers wait behind the leader");
            leader.interrupt();
            joinAll(threads);
            T.eq(1, errors.size(), "the interrupted leader failed");
            T.eq(5, results.size(), "all five waiters returned");
            T.eq(6, calls.get(), "each waiter loaded for itself");
        });

        T.test("cache: an uncacheable leader response is not shared", () -> {
            AtomicLong clock = new AtomicLong(0);
            HttpWebCache cache = newCache(clock);
            AtomicInteger calls = new AtomicInteger();
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            Loader loader = () -> {
                int n = calls.incrementAndGet();
                if (n == 1) {
                    entered.countDown();
                    release.await();
                    return response(200, "leader", "Cache-Control: no-store");
                }
                return response(200, "own-" + n, "Cache-Control: no-store");
            };
            runSharingCheck(cache, loader, entered, release, calls, "leader", 10);
            T.eq(0, cache.size(), "nothing stored");
        });

        T.test("cache: a leader response that varies on a header is not shared", () -> {
            AtomicLong clock = new AtomicLong(0);
            HttpWebCache cache = newCache(clock);
            AtomicInteger calls = new AtomicInteger();
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            Loader loader = () -> {
                int n = calls.incrementAndGet();
                if (n == 1) {
                    entered.countDown();
                    release.await();
                    return response(200, "leader", "Vary: Accept-Encoding", "Cache-Control: max-age=60");
                }
                return response(200, "own-" + n, "Vary: Accept-Encoding", "Cache-Control: max-age=60");
            };
            runSharingCheck(cache, loader, entered, release, calls, "leader", 10);
        });

        T.test("cache: a waiter times out while the leader is still loading", () -> {
            AtomicLong clock = new AtomicLong(0);
            HttpWebCache cache = newCache(clock);
            AtomicInteger calls = new AtomicInteger();
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            Loader leaderLoader = () -> {
                calls.incrementAndGet();
                entered.countDown();
                release.await();
                return response(200, "slow", "Cache-Control: max-age=60");
            };
            HttpMessage req = request("");
            ConcurrentLinkedQueue<Result> results = new ConcurrentLinkedQueue<>();
            ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
            Thread leader = spawn(cache, req, leaderLoader, 10_000, results, errors);
            T.check(entered.await(5, TimeUnit.SECONDS), "leader reached the backend");
            Loader never = () -> {
                calls.incrementAndGet();
                return response(200, "never", "Cache-Control: max-age=60");
            };
            T.throwsA(TimeoutException.class, () -> cache.fetch(req, never, 50));
            release.countDown();
            joinAll(List.of(leader));
            T.eq(1, calls.get(), "the timed-out waiter did not call the backend");
            T.eq(1, results.size(), "the leader still answered");
            T.eq("slow", results.peek().response().getBodyAsString(), "leader body");
        });

        T.test("cache: clear, reconfigure and counters", () -> {
            AtomicLong clock = new AtomicLong(0);
            HttpWebCache cache = newCache(clock);
            Loader origin = () -> response(200, "x", "Cache-Control: max-age=60");
            cache.fetch(target("/a"), origin, 5_000);
            cache.fetch(target("/b"), origin, 5_000);
            cache.fetch(target("/a"), origin, 5_000);
            T.eq(2, cache.size(), "two entries");
            T.eq(1L, cache.getHits(), "one hit");
            T.eq(2L, cache.getMisses(), "two misses");
            cache.reconfigure(TTL_MS, 1, 1 << 20, 1 << 16);
            T.eq(1, cache.size(), "reconfigure trims to the new entry limit");
            cache.clear();
            T.eq(0, cache.size(), "clear removes entries");
            T.eq(0L, cache.bytes(), "clear resets bytes");
        });

        T.test("cache: invalid settings are refused", () -> {
            T.throwsA(IllegalArgumentException.class, () -> new HttpWebCache(-1, 10, 1, 1, () -> 0L));
            T.throwsA(IllegalArgumentException.class, () -> new HttpWebCache(1, -1, 1, 1, () -> 0L));
        });

        T.test("cache: a limit of zero turns storage off, as the config allows", () -> {
            int[][] limits = {{0, 1000, 1000}, {10, 0, 0}, {10, 1000, 0}};
            for (int[] l : limits) {
                HttpWebCache cache = newCache(new AtomicLong(0));
                AtomicInteger calls = new AtomicInteger();
                Loader origin = origin(calls, () -> response(200, "body", "Cache-Control: max-age=60"));
                cache.fetch(request(""), origin, 5_000);
                cache.reconfigure(TTL_MS, l[0], l[1], l[2]);
                cache.fetch(request("X-New: 1"), origin, 5_000);
                cache.fetch(target("/other"), origin, 5_000);
                Result again = cache.fetch(target("/other"), origin, 5_000);
                T.eq(Status.MISS, again.status(), "nothing new is stored");
            }
        });
    }

    // ----- helpers -------------------------------------------------------------------------------------------

    private static HttpWebCache newCache(AtomicLong clock) {
        return new HttpWebCache(TTL_MS, 100, 1 << 20, 1 << 16, clock::get);
    }

    /** Counts backend calls and returns a fresh response each time. */
    private static Loader origin(AtomicInteger calls, Supplier<HttpMessage> response) {
        return () -> {
            calls.incrementAndGet();
            return response.get();
        };
    }

    private static Loader variantOrigin(AtomicInteger calls, String encoding) {
        return origin(calls, () -> response(200, "body-" + encoding, "Vary: Accept-Encoding",
                "Cache-Control: max-age=60"));
    }

    /** GET /x with Host example.com and the given headers, separated by '|'. */
    private static HttpMessage request(String headers) {
        return requestLine("GET", "/x", "example.com", headers);
    }

    private static HttpMessage method(String method) {
        return requestLine(method, "/x", "example.com", "");
    }

    private static HttpMessage target(String path) {
        return requestLine("GET", path, "example.com", "");
    }

    private static HttpMessage hostRequest(String host, String path) {
        return requestLine("GET", path, host, "");
    }

    private static HttpMessage requestLine(String method, String path, String host, String headers) {
        List<String> lines = new ArrayList<>();
        lines.add("Host: " + host);
        for (String h : headers.split("\\|")) {
            if (!h.isBlank()) {
                lines.add(h);
            }
        }
        return message(method + " " + path + " HTTP/1.1", "", lines.toArray(new String[0]));
    }

    private static HttpMessage response(int status, String body, String... headers) {
        return message("HTTP/1.1 " + status + " Status", body, headers);
    }

    private static HttpMessage message(String startLine, String body, String... headers) {
        HttpMessage m = new HttpMessage(startLine, Map.of(), body.getBytes(StandardCharsets.UTF_8));
        for (String h : headers) {
            int colon = h.indexOf(':');
            m.addHeader(h.substring(0, colon).trim(), h.substring(colon + 1).trim());
        }
        return m;
    }

    private static Thread spawn(HttpWebCache cache, HttpMessage req, Loader loader, long timeoutMs,
                                ConcurrentLinkedQueue<Result> results, ConcurrentLinkedQueue<Throwable> errors) {
        Thread t = new Thread(() -> {
            try {
                results.add(cache.fetch(req, loader, timeoutMs));
            } catch (Throwable e) {
                errors.add(e);
            }
        });
        t.start();
        return t;
    }

    /**
     * Leader blocks, ten waiters join, leader is released. Waiters must not receive the leader's response.
     */
    private static void runSharingCheck(HttpWebCache cache, Loader loader, CountDownLatch entered,
                                        CountDownLatch release, AtomicInteger calls, String leaderBody,
                                        int waiters) throws Exception {
        HttpMessage req = request("");
        ConcurrentLinkedQueue<Result> results = new ConcurrentLinkedQueue<>();
        ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        List<Thread> threads = new ArrayList<>();
        threads.add(spawn(cache, req, loader, 10_000, results, errors));
        T.check(entered.await(5, TimeUnit.SECONDS), "leader reached the backend");
        for (int i = 0; i < waiters; i++) {
            threads.add(spawn(cache, req, loader, 10_000, results, errors));
        }
        T.eventually(5_000, () -> cache.waiters() == waiters, "waiters queue behind the leader");
        release.countDown();
        joinAll(threads);
        T.eq(List.of(), new ArrayList<>(errors), "no errors");
        T.eq(waiters + 1, calls.get(), "every waiter called the backend itself");
        int leaderSeen = 0;
        for (Result r : results) {
            T.eq(Status.MISS, r.status(), "every caller was a MISS");
            if (r.response().getBodyAsString().equals(leaderBody)) {
                leaderSeen++;
            }
        }
        T.eq(1, leaderSeen, "only the leader got its own response");
        T.eq(waiters + 1, results.size(), "all callers answered");
    }

    private static int count(ConcurrentLinkedQueue<Result> results, Status status) {
        int n = 0;
        for (Result r : results) {
            if (r.status() == status) {
                n++;
            }
        }
        return n;
    }

    private static void joinAll(List<Thread> threads) throws InterruptedException {
        for (Thread t : threads) {
            t.join(20_000);
            T.check(!t.isAlive(), "thread did not finish");
        }
    }
}
