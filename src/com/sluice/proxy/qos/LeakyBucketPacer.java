package com.sluice.proxy.qos;

import com.sluice.proxy.config.ProxyConfig;

/**
 * Outbound Leaky Bucket pacer (QoS Traffic Shaping).
 * Smooths the dispatch rate toward backend servers using a fixed leak interval,
 * preventing sudden micro-bursts from overwhelming backend TCP accept queues.
 */
public class LeakyBucketPacer {

    private final long leakIntervalNanos;
    private long nextAllowedNanos;

    public LeakyBucketPacer() {
        this(ProxyConfig.LEAK_INTERVAL_MS);
    }

    public LeakyBucketPacer(long leakIntervalMs) {
        this.leakIntervalNanos = leakIntervalMs * 1_000_000L;
        this.nextAllowedNanos = System.nanoTime();
    }

    /**
     * Blocks the calling dispatch thread until the next leak slot is available.
     */
    public void pace() throws InterruptedException {
        long waitNanos;
        synchronized (this) {
            long now = System.nanoTime();
            if (now >= nextAllowedNanos) {
                nextAllowedNanos = now + leakIntervalNanos;
                return;
            }
            waitNanos = nextAllowedNanos - now;
            nextAllowedNanos += leakIntervalNanos;
        }
        long millis = waitNanos / 1_000_000L;
        int nanos = (int) (waitNanos % 1_000_000L);
        Thread.sleep(millis, nanos);
    }
}
