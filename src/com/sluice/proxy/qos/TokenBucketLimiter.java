package com.sluice.proxy.qos;

import com.sluice.proxy.config.ProxyConfig;

import java.util.concurrent.ConcurrentHashMap;

/**
 * Per-client Token Bucket rate limiter (QoS Traffic Policing).
 * Keyed by X-Client-ID header (or client IP fallback). Uses monotonic System.nanoTime()
 * for drift-free token refill and enforces burst capacity.
 */
public class TokenBucketLimiter {

    private final double capacity;
    private final double refillPerSec;
    private final ConcurrentHashMap<String, Bucket> buckets = new ConcurrentHashMap<>();

    public TokenBucketLimiter() {
        this(ProxyConfig.TOKEN_BUCKET_CAPACITY, ProxyConfig.TOKEN_REFILL_PER_SEC);
    }

    public TokenBucketLimiter(double capacity, double refillPerSec) {
        this.capacity = capacity;
        this.refillPerSec = refillPerSec;
    }

    /**
     * Attempts to consume 1 token for the given client.
     *
     * @return 0 if allowed; otherwise the number of seconds to wait (Retry-After)
     */
    public long tryConsume(String clientKey) {
        Bucket bucket = buckets.computeIfAbsent(clientKey, k -> new Bucket(capacity));
        return bucket.tryConsume(capacity, refillPerSec);
    }

    private static final class Bucket {
        private double tokens;
        private long lastRefillNanos;

        Bucket(double initialCapacity) {
            this.tokens = initialCapacity;
            this.lastRefillNanos = System.nanoTime();
        }

        synchronized long tryConsume(double capacity, double refillPerSec) {
            long now = System.nanoTime();
            double elapsedSec = (now - lastRefillNanos) / 1_000_000_000.0;
            if (elapsedSec > 0) {
                tokens = Math.min(capacity, tokens + elapsedSec * refillPerSec);
                lastRefillNanos = now;
            }
            if (tokens >= 1.0) {
                tokens -= 1.0;
                return 0L;
            }
            double deficit = 1.0 - tokens;
            return Math.max(1L, (long) Math.ceil(deficit / refillPerSec));
        }
    }
}
