package com.sluice.proxy.scheduling;

import com.sluice.proxy.scheduling.WeightedFairQueueScheduler.Priority;
import com.sluice.proxy.testing.T;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

public final class WfqTests {

    private WfqTests() {
    }

    public static void register() {
        T.test("wfq: exact 4:2:1 under saturation over 7000 dequeues", () -> {
            WeightedFairQueueScheduler<String> q = new WeightedFairQueueScheduler<>(20_000, 4, 2, 1);
            for (int i = 0; i < 10_000; i++) {
                T.check(q.enqueue("H" + i, Priority.HIGH), "enqueue H");
                T.check(q.enqueue("N" + i, Priority.NORMAL), "enqueue N");
                T.check(q.enqueue("L" + i, Priority.LOW), "enqueue L");
            }
            int high = 0;
            int normal = 0;
            int low = 0;
            List<String> first = new ArrayList<>();
            for (int i = 0; i < 7000; i++) {
                String item = q.dequeue();
                if (i < 7) {
                    first.add(item.substring(0, 1));
                }
                switch (item.charAt(0)) {
                    case 'H' -> high++;
                    case 'N' -> normal++;
                    default -> low++;
                }
            }
            T.eq(List.of("H", "H", "H", "H", "N", "N", "L"), first, "one cycle is HHHHNNL");
            T.eq(4000, high, "HIGH share");
            T.eq(2000, normal, "NORMAL share");
            T.eq(1000, low, "LOW share");
        });

        T.test("wfq: LOW is not starved by a HIGH flood", () -> {
            WeightedFairQueueScheduler<String> q = new WeightedFairQueueScheduler<>(20_000, 4, 2, 1);
            for (int i = 0; i < 10_000; i++) {
                q.enqueue("L" + i, Priority.LOW);
            }
            int low = 0;
            int high = 0;
            for (int i = 0; i < 7000; i++) {
                while (q.size(Priority.HIGH) < 50) {
                    q.enqueue("H", Priority.HIGH);
                }
                String item = q.dequeue();
                if (item.startsWith("L")) {
                    low++;
                } else {
                    high++;
                }
            }
            T.eq(1400, low, "LOW gets one slot in every five while HIGH is busy");
            T.eq(5600, high, "HIGH gets the other four");
        });

        T.test("wfq: work conserving when a class is empty", () -> {
            WeightedFairQueueScheduler<String> q = new WeightedFairQueueScheduler<>(1000, 4, 2, 1);
            for (int i = 0; i < 100; i++) {
                q.enqueue("L" + i, Priority.LOW);
            }
            for (int i = 0; i < 100; i++) {
                T.eq("L" + i, q.dequeue(), "LOW is served back to back");
            }
        });

        T.test("wfq: remove takes a cancelled item out at once, matched by identity", () -> {
            WeightedFairQueueScheduler<String> q = new WeightedFairQueueScheduler<>(10, 4, 2, 1);
            String a = new String("a");
            String b = new String("b");
            String c = new String("c");
            q.enqueue(a, Priority.NORMAL);
            q.enqueue(b, Priority.NORMAL);
            q.enqueue(c, Priority.NORMAL);
            T.check(q.remove(b, Priority.NORMAL), "b removed");
            T.check(!q.remove(b, Priority.NORMAL), "b is gone");
            T.check(!q.remove(new String("a"), Priority.NORMAL), "an equal but different object is not removed");
            T.check(!q.remove(a, Priority.HIGH), "wrong class does not match");
            T.eq(2, q.size(), "size after remove");
            T.eq(2, q.size(Priority.NORMAL), "size of class after remove");
            T.check(a == q.dequeue(), "a comes out first");
            T.check(c == q.dequeue(), "c comes out second");
        });

        T.test("wfq: cancelled items do not use up a class's quota", () -> {
            WeightedFairQueueScheduler<String> q = new WeightedFairQueueScheduler<>(100, 4, 2, 1);
            List<String> cancelled = new ArrayList<>();
            for (int i = 1; i <= 4; i++) {
                String h = "h" + i;
                cancelled.add(h);
                q.enqueue(h, Priority.HIGH);
            }
            for (int i = 5; i <= 8; i++) {
                q.enqueue("h" + i, Priority.HIGH);
            }
            for (int i = 1; i <= 2; i++) {
                q.enqueue("n" + i, Priority.NORMAL);
            }
            for (String h : cancelled) {
                T.check(q.remove(h, Priority.HIGH), "cancel " + h);
            }
            List<String> out = new ArrayList<>();
            for (int i = 0; i < 6; i++) {
                out.add(q.dequeue());
            }
            T.eq(List.of("h5", "h6", "h7", "h8", "n1", "n2"), out, "HIGH keeps its full quota of 4 for live items");
        });

        T.test("wfq: close wakes a blocked consumer, which returns null", () -> {
            WeightedFairQueueScheduler<String> q = new WeightedFairQueueScheduler<>(10, 4, 2, 1);
            AtomicReference<String> got = new AtomicReference<>("unset");
            Thread consumer = new Thread(() -> {
                try {
                    got.set(q.dequeue());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            consumer.start();
            T.eventually(5_000, () -> consumer.getState() == Thread.State.WAITING, "consumer parks");
            q.close();
            consumer.join(5_000);
            T.check(!consumer.isAlive(), "consumer returned after close");
            T.eq(null, got.get(), "closed and empty gives null");
        });

        T.test("wfq: close wakes every waiter and still hands out queued items", () -> {
            WeightedFairQueueScheduler<String> q = new WeightedFairQueueScheduler<>(10, 4, 2, 1);
            List<Thread> waiters = new ArrayList<>();
            ConcurrentLinkedQueue<String> results = new ConcurrentLinkedQueue<>();
            for (int i = 0; i < 4; i++) {
                Thread t = new Thread(() -> {
                    try {
                        results.add(String.valueOf(q.dequeue()));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
                waiters.add(t);
                t.start();
            }
            for (Thread t : waiters) {
                T.eventually(5_000, () -> t.getState() == Thread.State.WAITING, "waiter parks");
            }
            q.close();
            for (Thread t : waiters) {
                t.join(5_000);
                T.check(!t.isAlive(), "waiter returned after close");
            }
            T.eq(List.of("null", "null", "null", "null"), new ArrayList<>(results), "every waiter got null");
            T.check(!q.enqueue("late", Priority.HIGH), "enqueue after close is refused");
        });

        T.test("wfq: queued items remain after close, then null", () -> {
            WeightedFairQueueScheduler<String> q = new WeightedFairQueueScheduler<>(10, 4, 2, 1);
            q.enqueue("x", Priority.LOW);
            q.close();
            T.eq("x", q.dequeue(), "queued item still delivered");
            T.eq(null, q.dequeue(), "then null without blocking");
        });

        T.test("wfq: reconfigure wakes waiters and applies new capacity and weights", () -> {
            WeightedFairQueueScheduler<String> q = new WeightedFairQueueScheduler<>(2, 4, 2, 1);
            AtomicReference<String> got = new AtomicReference<>();
            Thread consumer = new Thread(() -> {
                try {
                    got.set(q.dequeue());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            consumer.start();
            T.eventually(5_000, () -> consumer.getState() == Thread.State.WAITING, "consumer parks");
            q.reconfigure(2, 1, 1, 1);
            T.check(q.enqueue("first", Priority.HIGH), "first item accepted");
            consumer.join(5_000);
            T.eq("first", got.get(), "the waiting consumer received the item");
            T.check(q.enqueue("b", Priority.HIGH), "b");
            T.check(q.enqueue("c", Priority.HIGH), "c");
            T.check(!q.enqueue("d", Priority.HIGH), "full at the old limit of 2");
            q.reconfigure(3, 1, 1, 1);
            T.check(q.enqueue("d", Priority.HIGH), "accepted after the limit rose to 3");
        });

        T.test("wfq: reconfigured weights give the new ratio", () -> {
            WeightedFairQueueScheduler<String> q = new WeightedFairQueueScheduler<>(1000, 4, 2, 1);
            for (int i = 0; i < 1000; i++) {
                q.enqueue("H" + i, Priority.HIGH);
                q.enqueue("N" + i, Priority.NORMAL);
                q.enqueue("L" + i, Priority.LOW);
            }
            q.reconfigure(1000, 1, 1, 1);
            int high = 0;
            int normal = 0;
            int low = 0;
            for (int i = 0; i < 300; i++) {
                switch (q.dequeue().charAt(0)) {
                    case 'H' -> high++;
                    case 'N' -> normal++;
                    default -> low++;
                }
            }
            T.eq(100, high, "HIGH at weight 1");
            T.eq(100, normal, "NORMAL at weight 1");
            T.eq(100, low, "LOW at weight 1");
        });

        T.test("wfq: concurrent producers and consumers lose and duplicate nothing", () -> {
            WeightedFairQueueScheduler<String> q = new WeightedFairQueueScheduler<>(1_000_000, 4, 2, 1);
            int producers = 4;
            int perProducer = 5000;
            CountDownLatch go = new CountDownLatch(1);
            List<Thread> prodThreads = new ArrayList<>();
            for (int p = 0; p < producers; p++) {
                final int id = p;
                Thread t = new Thread(() -> {
                    awaitQuietly(go);
                    Priority[] all = Priority.values();
                    for (int i = 0; i < perProducer; i++) {
                        q.enqueue("p" + id + "-" + i, all[(i + id) % all.length]);
                    }
                });
                prodThreads.add(t);
                t.start();
            }
            List<ConcurrentLinkedQueue<String>> taken = new ArrayList<>();
            List<Thread> consThreads = new ArrayList<>();
            for (int c = 0; c < 4; c++) {
                ConcurrentLinkedQueue<String> mine = new ConcurrentLinkedQueue<>();
                taken.add(mine);
                Thread t = new Thread(() -> {
                    try {
                        String item;
                        while ((item = q.dequeue()) != null) {
                            mine.add(item);
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
                consThreads.add(t);
                t.start();
            }
            go.countDown();
            for (Thread t : prodThreads) {
                t.join(30_000);
            }
            q.close();
            for (Thread t : consThreads) {
                t.join(30_000);
                T.check(!t.isAlive(), "consumer finished");
            }
            Set<String> seen = new HashSet<>();
            int total = 0;
            for (ConcurrentLinkedQueue<String> part : taken) {
                for (String item : part) {
                    total++;
                    T.check(seen.add(item), "duplicate " + item);
                }
            }
            T.eq(producers * perProducer, total, "every item came out");
            T.eq(producers * perProducer, seen.size(), "every item came out once");
        });

        T.test("wfq: invalid settings are refused", () -> {
            T.throwsA(IllegalArgumentException.class, () -> new WeightedFairQueueScheduler<String>(10, 0, 2, 1));
            T.throwsA(IllegalArgumentException.class, () -> new WeightedFairQueueScheduler<String>(0, 4, 2, 1));
            T.throwsA(IllegalArgumentException.class, () -> new WeightedFairQueueScheduler<String>(10, 4, 2, 1)
                    .reconfigure(10, 4, -1, 1));
        });

        T.test("wfq: Priority.fromHeader parses case-insensitively under any locale", () -> {
            Locale prev = Locale.getDefault();
            try {
                Locale.setDefault(Locale.forLanguageTag("tr-TR"));
                T.eq(Priority.HIGH, Priority.fromHeader("high"), "lowercase high in tr-TR");
                T.eq(Priority.HIGH, Priority.fromHeader("  High "), "mixed case high");
                T.eq(Priority.LOW, Priority.fromHeader("low"), "lowercase low");
                T.eq(Priority.NORMAL, Priority.fromHeader("normal"), "normal");
                T.eq(Priority.NORMAL, Priority.fromHeader(null), "null defaults to normal");
                T.eq(Priority.NORMAL, Priority.fromHeader("  "), "blank defaults to normal");
            } finally {
                Locale.setDefault(prev);
            }
        });
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
