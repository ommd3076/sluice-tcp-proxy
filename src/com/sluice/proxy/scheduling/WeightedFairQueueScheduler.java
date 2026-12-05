package com.sluice.proxy.scheduling;

import com.sluice.proxy.config.ProxyConfig;

import java.util.ArrayDeque;
import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Weighted Fair Queueing (WFQ) / Deficit Round-Robin packet scheduler.
 * Maintains 3 priority queues (HIGH, NORMAL, LOW) with a 4:2:1 weight ratio
 * so high-priority traffic is protected during low-priority floods while LOW
 * still makes starvation-free progress.
 */
public class WeightedFairQueueScheduler<T> {

    public enum Priority {
        HIGH, NORMAL, LOW;

        public static Priority fromHeader(String value) {
            if (value == null || value.isBlank()) {
                return NORMAL;
            }
            return switch (value.trim().toUpperCase()) {
                case "HIGH" -> HIGH;
                case "LOW" -> LOW;
                default -> NORMAL;
            };
        }
    }

    private final Map<Priority, ArrayDeque<T>> queues = new EnumMap<>(Priority.class);
    private final Map<Priority, Integer> weights = new EnumMap<>(Priority.class);
    private final Priority[] cycleOrder = {Priority.HIGH, Priority.NORMAL, Priority.LOW};

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition notEmpty = lock.newCondition();
    private final int maxPerQueue;

    private int cycleIdx = 0;
    private int remainingQuota;

    public WeightedFairQueueScheduler() {
        this(ProxyConfig.WFQ_QUEUE_CAPACITY);
    }

    public WeightedFairQueueScheduler(int maxPerQueue) {
        this.maxPerQueue = maxPerQueue;
        for (Priority p : Priority.values()) {
            queues.put(p, new ArrayDeque<>());
        }
        weights.put(Priority.HIGH, ProxyConfig.WFQ_WEIGHT_HIGH);
        weights.put(Priority.NORMAL, ProxyConfig.WFQ_WEIGHT_NORMAL);
        weights.put(Priority.LOW, ProxyConfig.WFQ_WEIGHT_LOW);
        remainingQuota = weights.get(cycleOrder[cycleIdx]);
    }

    public boolean enqueue(T item, Priority priority) {
        lock.lock();
        try {
            ArrayDeque<T> q = queues.get(priority);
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

    public T dequeue() throws InterruptedException {
        lock.lock();
        try {
            while (totalSize() == 0) {
                notEmpty.await();
            }
            while (true) {
                Priority current = cycleOrder[cycleIdx];
                ArrayDeque<T> q = queues.get(current);
                if (!q.isEmpty() && remainingQuota > 0) {
                    remainingQuota--;
                    if (remainingQuota == 0) {
                        advanceCycle();
                    }
                    return q.removeFirst();
                }
                advanceCycle();
            }
        } finally {
            lock.unlock();
        }
    }

    private void advanceCycle() {
        cycleIdx = (cycleIdx + 1) % cycleOrder.length;
        remainingQuota = weights.get(cycleOrder[cycleIdx]);
    }

    private int totalSize() {
        return queues.get(Priority.HIGH).size()
                + queues.get(Priority.NORMAL).size()
                + queues.get(Priority.LOW).size();
    }
}
