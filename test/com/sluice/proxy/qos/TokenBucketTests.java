package com.sluice.proxy.qos;

import com.sluice.proxy.testing.T;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public final class TokenBucketTests {

    private static final long SEC = 1_000_000_000L;

    private TokenBucketTests() {
    }

    public static void register() {
        T.test("token bucket: 32 threads on one bucket with a fixed clock grant exactly the capacity", () -> {
            AtomicLong now = new AtomicLong(5 * SEC);
            TokenBucketLimiter limiter = new TokenBucketLimiter(50, 1, 10, now::get);
            AtomicInteger granted = new AtomicInteger();
            CountDownLatch start = new CountDownLatch(1);
            List<Thread> threads = new ArrayList<>();
            for (int t = 0; t < 32; t++) {
                Thread th = new Thread(() -> {
                    try {
                        start.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    for (int i = 0; i < 100; i++) {
                        if (limiter.tryConsume("one") == 0L) {
                            granted.incrementAndGet();
                        }
                    }
                });
                threads.add(th);
                th.start();
            }
            start.countDown();
            for (Thread th : threads) {
                th.join(10_000);
                T.check(!th.isAlive(), "worker did not finish");
            }
            T.eq(50, granted.get(), "exactly the capacity is granted");
        });

        T.test("token bucket: refill maths at 2 tokens per second with capacity 10", () -> {
            AtomicLong now = new AtomicLong(0);
            TokenBucketLimiter l = new TokenBucketLimiter(10, 2, 10, now::get);
            for (int i = 0; i < 10; i++) {
                T.eq(0L, l.tryConsume("k"), "burst token " + i);
            }
            T.eq(1L, l.tryConsume("k"), "empty bucket: one token takes 0.5 s, rounded up to 1 s");
            now.addAndGet(SEC / 2);
            T.eq(0L, l.tryConsume("k"), "0.5 s refills exactly one token");
            T.eq(1L, l.tryConsume("k"), "empty again");
            now.addAndGet(SEC / 4);
            T.eq(1L, l.tryConsume("k"), "0.25 s gives half a token, still refused");
            now.addAndGet(SEC / 4);
            T.eq(0L, l.tryConsume("k"), "0.5 s in total refills the second token");
            now.addAndGet(1000 * SEC);
            for (int i = 0; i < 10; i++) {
                T.eq(0L, l.tryConsume("k"), "idle time never exceeds capacity: token " + i);
            }
            T.eq(1L, l.tryConsume("k"), "the 11th request after a long idle is refused");
        });

        T.test("token bucket: Retry-After is whole seconds, at least 1", () -> {
            AtomicLong now = new AtomicLong(0);
            TokenBucketLimiter l = new TokenBucketLimiter(10, 0.5, 10, now::get);
            for (int i = 0; i < 10; i++) {
                l.tryConsume("k");
            }
            T.eq(2L, l.tryConsume("k"), "one token at 0.5 per second is 2 s");
        });

        T.test("token bucket: refill stays correct when nanoTime wraps past Long.MAX_VALUE", () -> {
            AtomicLong now = new AtomicLong(Long.MAX_VALUE - SEC / 2);
            TokenBucketLimiter l = new TokenBucketLimiter(1, 1, 10, now::get);
            T.eq(0L, l.tryConsume("k"), "first token");
            now.addAndGet(3 * SEC / 2);
            T.check(now.get() < 0, "the clock must have wrapped into negative values");
            T.eq(0L, l.tryConsume("k"), "1.5 s later across the wrap the bucket has refilled");
            T.eq(1L, l.tryConsume("k"), "and is empty again");
        });

        T.test("token bucket: 100,000 distinct keys never exceed maxClients", () -> {
            AtomicLong now = new AtomicLong(SEC);
            TokenBucketLimiter l = new TokenBucketLimiter(5, 1, 100, now::get);
            for (int i = 0; i < 100_000; i++) {
                l.tryConsume("client-" + i);
                if (l.size() > 100) {
                    throw new AssertionError("table grew to " + l.size() + " at key " + i);
                }
            }
            T.eq(100, l.size(), "table holds exactly maxClients keyed buckets");
        });

        T.test("token bucket: keys beyond a full table share one overflow bucket", () -> {
            AtomicLong now = new AtomicLong(SEC);
            TokenBucketLimiter l = new TokenBucketLimiter(5, 1, 100, now::get);
            for (int i = 0; i < 100; i++) {
                T.eq(0L, l.tryConsume("in-" + i), "table slot for in-" + i);
            }
            int allowed = 0;
            for (int i = 0; i < 1000; i++) {
                if (l.tryConsume("out-" + i) == 0L) {
                    allowed++;
                }
            }
            T.eq(5, allowed, "all table-less clients draw from one overflow bucket of 5 tokens");
            T.eq(100, l.size(), "overflow does not add table entries");
        });

        T.test("token bucket: eviction takes only completely refilled buckets", () -> {
            AtomicLong now = new AtomicLong(0);
            TokenBucketLimiter l = new TokenBucketLimiter(2, 1, 2, now::get);
            l.tryConsume("a");
            l.tryConsume("a");
            l.tryConsume("b");
            now.set(3 * SEC / 2);
            T.eq(0L, l.tryConsume("c"), "c is admitted");
            T.eq(2, l.size(), "the table is still bounded");
            T.eq(0L, l.tryConsume("a"), "a was not refilled, so it was kept: it has 1.5 tokens and takes one");
            T.eq(1L, l.tryConsume("a"), "half a token is left, so the next request is refused");
        });

        T.test("token bucket: a full table with nothing refilled sends new keys to overflow", () -> {
            AtomicLong now = new AtomicLong(0);
            TokenBucketLimiter l = new TokenBucketLimiter(1, 1, 1, now::get);
            T.eq(0L, l.tryConsume("a"), "a takes the only table slot");
            T.eq(0L, l.tryConsume("b"), "b gets the overflow bucket, which is full");
            T.eq(1L, l.tryConsume("c"), "c shares the same overflow bucket, now empty");
            T.eq(1, l.size(), "still one keyed bucket");
        });

        T.test("token bucket: reconfigure gives no free tokens", () -> {
            AtomicLong now = new AtomicLong(0);
            TokenBucketLimiter l = new TokenBucketLimiter(10, 1, 10, now::get);
            for (int i = 0; i < 10; i++) {
                l.tryConsume("k");
            }
            l.reconfigure(100, 1, 10);
            T.eq(1L, l.tryConsume("k"), "a larger capacity does not refill the used tokens");
            now.addAndGet(SEC);
            T.eq(0L, l.tryConsume("k"), "the new rate refills from the time it was applied");
            T.eq(1L, l.tryConsume("k"), "and no more");
        });

        T.test("token bucket: reconfigure keeps tokens used at the old rate", () -> {
            AtomicLong now = new AtomicLong(0);
            TokenBucketLimiter l = new TokenBucketLimiter(10, 1, 10, now::get);
            for (int i = 0; i < 10; i++) {
                l.tryConsume("k");
            }
            now.set(SEC / 2);
            l.reconfigure(10, 100, 10);
            T.eq(1L, l.tryConsume("k"), "half a token earned at the old rate is still short");
            now.addAndGet(SEC / 100);
            T.eq(0L, l.tryConsume("k"), "10 ms at the new rate adds a whole token");
        });

        T.test("token bucket: shrinking maxClients evicts only refilled buckets", () -> {
            AtomicLong now = new AtomicLong(0);
            TokenBucketLimiter l = new TokenBucketLimiter(2, 1, 10, now::get);
            for (int i = 0; i < 10; i++) {
                l.tryConsume("k" + i);
            }
            now.set(10 * SEC);
            l.reconfigure(2, 1, 3);
            T.eq(3, l.size(), "table fits the new bound");
        });

        T.test("token bucket: bound holds with 16 threads while buckets refill and are evicted", () -> {
            AtomicLong now = new AtomicLong(0);
            TokenBucketLimiter l = new TokenBucketLimiter(1, 1000, 64, now::get);
            AtomicInteger violations = new AtomicInteger();
            CountDownLatch start = new CountDownLatch(1);
            List<Thread> threads = new ArrayList<>();
            for (int t = 0; t < 16; t++) {
                final int id = t;
                Thread th = new Thread(() -> {
                    try {
                        start.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    for (int i = 0; i < 5000; i++) {
                        now.addAndGet(SEC / 1000);
                        l.tryConsume("t-" + id + "-" + (i % 700));
                        if (l.size() > 64) {
                            violations.incrementAndGet();
                        }
                    }
                });
                threads.add(th);
                th.start();
            }
            start.countDown();
            for (Thread th : threads) {
                th.join(20_000);
                T.check(!th.isAlive(), "worker did not finish");
            }
            T.eq(0, violations.get(), "the table never went over 64");
            T.check(l.size() <= 64, "final size within bound");
        });

        T.test("token bucket: invalid parameters are refused", () -> {
            T.throwsA(IllegalArgumentException.class, () -> new TokenBucketLimiter(0.5, 1, 10, () -> 0L));
            T.throwsA(IllegalArgumentException.class, () -> new TokenBucketLimiter(1, 0, 10, () -> 0L));
            T.throwsA(IllegalArgumentException.class, () -> new TokenBucketLimiter(1, 1, 0, () -> 0L));
        });
    }
}
