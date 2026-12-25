package com.sluice.proxy.qos;

import com.sluice.proxy.testing.T;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public final class PacerTests {

    private static final long MS = 1_000_000L;

    private PacerTests() {
    }

    public static void register() {
        T.test("pacer: slots are one interval apart, the first is immediate", () -> {
            AtomicLong now = new AtomicLong(0);
            List<Long> sleeps = new ArrayList<>();
            LeakyBucketPacer p = new LeakyBucketPacer(100, now::get, nanos -> {
                sleeps.add(nanos);
                now.addAndGet(nanos);
            });
            for (int i = 0; i < 5; i++) {
                p.pace();
            }
            T.eq(List.of(100 * MS, 100 * MS, 100 * MS, 100 * MS), sleeps, "four waits of one interval");
        });

        T.test("pacer: an idle pacer does not make the next caller wait", () -> {
            AtomicLong now = new AtomicLong(0);
            List<Long> sleeps = new ArrayList<>();
            LeakyBucketPacer p = new LeakyBucketPacer(100, now::get, nanos -> sleeps.add(nanos));
            p.pace();
            now.set(10_000 * MS);
            p.pace();
            T.eq(List.of(), sleeps, "no sleep after a long idle");
        });

        T.test("pacer: reconfigure applies to slots reserved after it, not to reserved ones", () -> {
            AtomicLong now = new AtomicLong(0);
            List<Long> sleeps = new ArrayList<>();
            LeakyBucketPacer p = new LeakyBucketPacer(100, now::get, nanos -> {
                sleeps.add(nanos);
                now.addAndGet(nanos);
            });
            p.pace();
            p.pace();
            p.reconfigure(10);
            p.pace();
            p.pace();
            T.eq(List.of(100 * MS, 100 * MS, 10 * MS), sleeps, "the slot after the reconfigure is 10 ms apart");
        });

        T.test("pacer: an interrupted wait gives its slot back when nothing was reserved after it", () -> {
            AtomicLong now = new AtomicLong(0);
            AtomicBoolean interruptNext = new AtomicBoolean(true);
            List<Long> sleeps = new ArrayList<>();
            LeakyBucketPacer p = new LeakyBucketPacer(100, now::get, nanos -> {
                if (interruptNext.getAndSet(false)) {
                    throw new InterruptedException("cancelled");
                }
                sleeps.add(nanos);
                now.addAndGet(nanos);
            });
            p.pace();
            T.throwsA(InterruptedException.class, () -> p.pace());
            p.pace();
            T.eq(List.of(100 * MS), sleeps, "the next caller takes the slot the cancelled one gave back");
        });

        T.test("pacer: a sleeping caller does not hold the lock", () -> {
            AtomicLong now = new AtomicLong(0);
            AtomicBoolean reconfigureDone = new AtomicBoolean(false);
            LeakyBucketPacer[] holder = new LeakyBucketPacer[1];
            holder[0] = new LeakyBucketPacer(100, now::get, nanos -> {
                Thread other = new Thread(() -> {
                    holder[0].reconfigure(50);
                    reconfigureDone.set(true);
                });
                other.start();
                other.join(5_000);
                now.addAndGet(nanos);
            });
            holder[0].pace();
            holder[0].pace();
            T.check(reconfigureDone.get(), "another thread could reconfigure while a caller slept");
        });

        T.test("pacer: negative interval is refused", () -> {
            T.throwsA(IllegalArgumentException.class, () -> new LeakyBucketPacer(-1));
            T.throwsA(IllegalArgumentException.class, () -> new LeakyBucketPacer(1).reconfigure(-5));
        });
    }
}
