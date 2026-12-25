package com.sluice.proxy.qos;

import com.sluice.proxy.config.ProxyConfig;

import java.util.HashMap;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.function.LongSupplier;

/**
 * Per-client Token Bucket rate limiter (QoS Traffic Policing).
 * Each client key gets a bucket of burst capacity that refills at a steady rate. Time is read from a monotonic
 * clock and only differences are used, so refill stays correct across nanoTime wrap-around.
 * The table holds at most maxClients keyed buckets. Only completely refilled buckets are evicted, and when none
 * is, new keys share one overflow bucket. All state sits behind one short lock, so eviction cannot race a consumer.
 */
public class TokenBucketLimiter {

    private static final long NANOS_PER_SECOND = 1_000_000_000L;
    private static final long FULL_MARGIN_NANOS = 1L;
    private static final long RETRY_MARGIN_NANOS = 1_000_000L;
    private static final long MAX_DELAY_NANOS = Long.MAX_VALUE / 4;

    private final LongSupplier clock;
    private final Object lock = new Object();
    private final HashMap<String, Bucket> buckets = new HashMap<>();
    private final PriorityQueue<FullEvent> fullQueue =
            new PriorityQueue<>((a, b) -> Long.signum(a.fullAt - b.fullAt));
    private double capacity;
    private double refillPerSec;
    private int maxClients;
    private Bucket overflow;

    public TokenBucketLimiter() {
        this(ProxyConfig.TOKEN_BUCKET_CAPACITY, ProxyConfig.TOKEN_REFILL_PER_SEC);
    }

    public TokenBucketLimiter(double capacity, double refillPerSec) {
        this(capacity, refillPerSec, ProxyConfig.MAX_CLIENTS, System::nanoTime);
    }

    public TokenBucketLimiter(double capacity, double refillPerSec, int maxClients, LongSupplier nanoClock) {
        validate(capacity, refillPerSec, maxClients);
        this.clock = Objects.requireNonNull(nanoClock, "nanoClock");
        this.capacity = capacity;
        this.refillPerSec = refillPerSec;
        this.maxClients = maxClients;
    }

    /**
     * Attempts to consume 1 token for the given client.
     *
     * @return 0 if allowed; otherwise the number of seconds to wait (Retry-After)
     */
    public long tryConsume(String clientKey) {
        Objects.requireNonNull(clientKey, "clientKey");
        synchronized (lock) {
            long now = clock.getAsLong();
            Bucket bucket = buckets.get(clientKey);
            if (bucket == null) {
                if (buckets.size() < maxClients || evictOneFull(now)) {
                    bucket = new Bucket(clientKey, capacity, now);
                    buckets.put(clientKey, bucket);
                    schedule(bucket);
                } else {
                    if (overflow == null) {
                        overflow = new Bucket(null, capacity, now);
                    }
                    bucket = overflow;
                }
            }
            return consume(bucket, now);
        }
    }

    /**
     * Changes rate and bounds. Tokens already in use are kept, so no bucket becomes full because of a change;
     * the new rate applies from each bucket's next refill. A shrinking table evicts only fully refilled buckets.
     */
    public void reconfigure(double capacity, double refillPerSec, int maxClients) {
        validate(capacity, refillPerSec, maxClients);
        synchronized (lock) {
            long now = clock.getAsLong();
            for (Bucket b : buckets.values()) {
                settle(b, now);
            }
            if (overflow != null) {
                settle(overflow, now);
            }
            this.capacity = capacity;
            this.refillPerSec = refillPerSec;
            this.maxClients = maxClients;
            for (Bucket b : buckets.values()) {
                b.tokens = Math.min(b.tokens, capacity);
            }
            if (overflow != null) {
                overflow.tokens = Math.min(overflow.tokens, capacity);
            }
            rebuildFullQueue();
            while (buckets.size() > maxClients && evictOneFull(now)) {
                // keep evicting fully refilled buckets until the table fits
            }
        }
    }

    public int size() {
        synchronized (lock) {
            return buckets.size();
        }
    }

    private long consume(Bucket b, long now) {
        settle(b, now);
        long retryAfter = 0L;
        if (b.tokens >= 1.0) {
            b.tokens -= 1.0;
        } else {
            retryAfter = Math.max(1L, (long) Math.ceil((1.0 - b.tokens) / refillPerSec));
        }
        if (b.key != null) {
            schedule(b);
        }
        return retryAfter;
    }

    private void settle(Bucket b, long now) {
        if (now - b.lastNanos > 0) {
            b.tokens = tokensAt(b, now);
            b.lastNanos = now;
        }
    }

    private double tokensAt(Bucket b, long now) {
        long elapsed = now - b.lastNanos;
        if (elapsed <= 0) {
            return b.tokens;
        }
        return Math.min(capacity, b.tokens + elapsed / (double) NANOS_PER_SECOND * refillPerSec);
    }

    private void schedule(Bucket b) {
        b.fullAt = fullAt(b);
        b.generation++;
        fullQueue.add(new FullEvent(b, b.generation, b.fullAt));
        if (fullQueue.size() > 2 * buckets.size() + 64) {
            rebuildFullQueue();
        }
    }

    private long fullAt(Bucket b) {
        double missing = capacity - b.tokens;
        if (missing <= 0) {
            return b.lastNanos;
        }
        double delay = Math.ceil(missing / refillPerSec * NANOS_PER_SECOND);
        if (delay >= MAX_DELAY_NANOS) {
            return b.lastNanos + MAX_DELAY_NANOS;
        }
        return b.lastNanos + (long) delay + FULL_MARGIN_NANOS;
    }

    private void rebuildFullQueue() {
        fullQueue.clear();
        for (Bucket b : buckets.values()) {
            schedule0(b);
        }
    }

    private void schedule0(Bucket b) {
        b.fullAt = fullAt(b);
        b.generation++;
        fullQueue.add(new FullEvent(b, b.generation, b.fullAt));
    }

    /**
     * Removes one keyed bucket that is completely refilled. The queue is ordered by the time each bucket becomes
     * full, so the scan stops at the first bucket that is still filling; stale entries are dropped as they surface.
     */
    private boolean evictOneFull(long now) {
        while (true) {
            FullEvent top = fullQueue.peek();
            if (top == null) {
                return false;
            }
            Bucket b = top.bucket;
            if (top.generation != b.generation || buckets.get(b.key) != b) {
                fullQueue.poll();
                continue;
            }
            if (top.fullAt - now > 0) {
                return false;
            }
            fullQueue.poll();
            if (tokensAt(b, now) >= capacity) {
                buckets.remove(b.key);
                return true;
            }
            b.generation++;
            b.fullAt = now + RETRY_MARGIN_NANOS;
            fullQueue.add(new FullEvent(b, b.generation, b.fullAt));
        }
    }

    private static void validate(double capacity, double refillPerSec, int maxClients) {
        if (!(capacity >= 1.0) || Double.isInfinite(capacity)) {
            throw new IllegalArgumentException("capacity must be at least 1: " + capacity);
        }
        if (!(refillPerSec > 0.0) || Double.isInfinite(refillPerSec)) {
            throw new IllegalArgumentException("refillPerSec must be positive: " + refillPerSec);
        }
        if (maxClients < 1) {
            throw new IllegalArgumentException("maxClients must be at least 1: " + maxClients);
        }
    }

    private static final class Bucket {
        final String key;
        double tokens;
        long lastNanos;
        long fullAt;
        int generation;

        Bucket(String key, double tokens, long now) {
            this.key = key;
            this.tokens = tokens;
            this.lastNanos = now;
            this.fullAt = now;
        }
    }

    private static final class FullEvent {
        final Bucket bucket;
        final int generation;
        final long fullAt;

        FullEvent(Bucket bucket, int generation, long fullAt) {
            this.bucket = bucket;
            this.generation = generation;
            this.fullAt = fullAt;
        }
    }
}
