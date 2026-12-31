package com.sluice.proxy.scheduling;

import com.sluice.proxy.config.ProxyConfig;

import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Weighted Fair Queueing (WFQ) / Deficit Round-Robin packet scheduler.
 * Maintains 3 priority queues (HIGH, NORMAL, LOW) with a 4:2:1 weight ratio
 * so high-priority traffic is protected during low-priority floods while LOW
 * still makes starvation-free progress. A class with no work is skipped, so the
 * scheduler never idles while work is queued. Caller code never runs under the lock.
 */
public class WeightedFairQueueScheduler<T> {

    public enum Priority {
        HIGH, NORMAL, LOW;

        public static Priority fromHeader(String value) {
            if (value == null || value.isBlank()) {
                return NORMAL;
            }
            return switch (value.trim().toUpperCase(Locale.ROOT)) {
                case "HIGH" -> HIGH;
                case "LOW" -> LOW;
                default -> NORMAL;
            };
        }
    }

    private static final Priority[] CYCLE = Priority.values();

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition notEmpty = lock.newCondition();
    private final List<ArrayDeque<T>> queues;
    private final int[] weights = new int[CYCLE.length];
    private int maxPerQueue;
    private int cycleIdx = 0;
    private int remainingQuota;
    private boolean closed;

    public WeightedFairQueueScheduler() {
        this(ProxyConfig.WFQ_QUEUE_CAPACITY);
    }

    public WeightedFairQueueScheduler(int maxPerQueue) {
        this(maxPerQueue, ProxyConfig.WFQ_WEIGHT_HIGH, ProxyConfig.WFQ_WEIGHT_NORMAL, ProxyConfig.WFQ_WEIGHT_LOW);
    }

    public WeightedFairQueueScheduler(int maxPerQueue, int high, int normal, int low) {
        validate(maxPerQueue, high, normal, low);
        this.queues = List.of(new ArrayDeque<>(), new ArrayDeque<>(), new ArrayDeque<>());
        this.maxPerQueue = maxPerQueue;
        applyWeights(high, normal, low);
        remainingQuota = weights[cycleIdx];
    }

    /**
     * Changes capacity and weights. Items already queued stay; new ones are refused while a queue is at the new limit.
     */
    public void reconfigure(int maxPerQueue, int high, int normal, int low) {
        validate(maxPerQueue, high, normal, low);
        lock.lock();
        try {
            this.maxPerQueue = maxPerQueue;
            applyWeights(high, normal, low);
            remainingQuota = Math.min(remainingQuota, weights[cycleIdx]);
            notEmpty.signalAll();
        } finally {
            lock.unlock();
        }
    }

    public boolean enqueue(T item, Priority priority) {
        Objects.requireNonNull(item, "item");
        Objects.requireNonNull(priority, "priority");
        lock.lock();
        try {
            if (closed) {
                return false;
            }
            ArrayDeque<T> q = queues.get(priority.ordinal());
            if (q.size() >= maxPerQueue) {
                return false;
            }
            q.addLast(item);
            notEmpty.signal();
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Removes a queued item, matched by identity. Returns false when it was already dequeued or never queued.
     */
    public boolean remove(T item, Priority priority) {
        Objects.requireNonNull(priority, "priority");
        lock.lock();
        try {
            Iterator<T> it = queues.get(priority.ordinal()).iterator();
            while (it.hasNext()) {
                if (it.next() == item) {
                    it.remove();
                    return true;
                }
            }
            return false;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Blocks until an item is available. Returns null once the scheduler is closed and drained.
     */
    public T dequeue() throws InterruptedException {
        lock.lock();
        try {
            while (totalSize() == 0 && !closed) {
                notEmpty.await();
            }
            if (totalSize() == 0) {
                return null;
            }
            T item = takeNext();
            if (totalSize() > 0) {
                notEmpty.signal();
            }
            return item;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Refuses new items and wakes every waiting consumer. Queued items can still be dequeued.
     */
    public void close() {
        lock.lock();
        try {
            closed = true;
            notEmpty.signalAll();
        } finally {
            lock.unlock();
        }
    }

    public int size() {
        lock.lock();
        try {
            return totalSize();
        } finally {
            lock.unlock();
        }
    }

    public int size(Priority priority) {
        Objects.requireNonNull(priority, "priority");
        lock.lock();
        try {
            return queues.get(priority.ordinal()).size();
        } finally {
            lock.unlock();
        }
    }

    /** Caller must hold the lock and know that some queue is not empty. */
    private T takeNext() {
        while (true) {
            ArrayDeque<T> q = queues.get(cycleIdx);
            if (!q.isEmpty() && remainingQuota > 0) {
                remainingQuota--;
                T item = q.removeFirst();
                if (remainingQuota == 0) {
                    advanceCycle();
                }
                return item;
            }
            advanceCycle();
        }
    }

    private void advanceCycle() {
        cycleIdx = (cycleIdx + 1) % CYCLE.length;
        remainingQuota = weights[cycleIdx];
    }

    private void applyWeights(int high, int normal, int low) {
        weights[Priority.HIGH.ordinal()] = high;
        weights[Priority.NORMAL.ordinal()] = normal;
        weights[Priority.LOW.ordinal()] = low;
    }

    private int totalSize() {
        int total = 0;
        for (ArrayDeque<T> q : queues) {
            total += q.size();
        }
        return total;
    }

    private static void validate(int maxPerQueue, int high, int normal, int low) {
        if (maxPerQueue < 1) {
            throw new IllegalArgumentException("maxPerQueue must be at least 1: " + maxPerQueue);
        }
        if (high < 1 || normal < 1 || low < 1) {
            throw new IllegalArgumentException("weights must be at least 1");
        }
    }
}
