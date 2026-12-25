package com.sluice.proxy.qos;

import com.sluice.proxy.config.ProxyConfig;

import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/**
 * Outbound Leaky Bucket pacer (QoS Traffic Shaping).
 * Smooths the dispatch rate toward backend servers using a fixed leak interval,
 * preventing sudden micro-bursts from overwhelming backend TCP accept queues.
 * A caller reserves its slot under a short lock and sleeps outside it. An interrupted caller gives its slot back
 * when no later slot was reserved after it; a gap left behind only makes pacing slower, never faster.
 */
public class LeakyBucketPacer {

    /** Blocks for the given time. Replaced in tests with a fake that advances a fake clock. */
    @FunctionalInterface
    public interface Sleeper {
        void sleepNanos(long nanos) throws InterruptedException;
    }

    private final LongSupplier clock;
    private final Sleeper sleeper;
    private final Object lock = new Object();
    private long leakIntervalNanos;
    private long nextAllowedNanos;

    public LeakyBucketPacer() {
        this(ProxyConfig.LEAK_INTERVAL_MS);
    }

    public LeakyBucketPacer(long leakIntervalMs) {
        this(leakIntervalMs, System::nanoTime, nanos -> TimeUnit.NANOSECONDS.sleep(nanos));
    }

    public LeakyBucketPacer(long leakIntervalMs, LongSupplier nanoClock, Sleeper sleeper) {
        validate(leakIntervalMs);
        this.clock = Objects.requireNonNull(nanoClock, "nanoClock");
        this.sleeper = Objects.requireNonNull(sleeper, "sleeper");
        this.leakIntervalNanos = leakIntervalMs * 1_000_000L;
        this.nextAllowedNanos = nanoClock.getAsLong();
    }

    /**
     * Applies to slots reserved after this call. Slots already reserved keep their time.
     */
    public void reconfigure(long leakIntervalMs) {
        validate(leakIntervalMs);
        synchronized (lock) {
            leakIntervalNanos = leakIntervalMs * 1_000_000L;
        }
    }

    /**
     * Blocks the calling dispatch thread until the next leak slot is available.
     */
    public void pace() throws InterruptedException {
        long slot;
        long slotEnd;
        long now;
        synchronized (lock) {
            now = clock.getAsLong();
            slot = (now - nextAllowedNanos >= 0) ? now : nextAllowedNanos;
            slotEnd = slot + leakIntervalNanos;
            nextAllowedNanos = slotEnd;
        }
        long wait = slot - now;
        if (wait <= 0) {
            return;
        }
        try {
            sleeper.sleepNanos(wait);
        } catch (InterruptedException e) {
            synchronized (lock) {
                if (nextAllowedNanos == slotEnd) {
                    nextAllowedNanos = slot;
                }
            }
            throw e;
        }
    }

    private static void validate(long leakIntervalMs) {
        if (leakIntervalMs < 0 || leakIntervalMs > Long.MAX_VALUE / 1_000_000L) {
            throw new IllegalArgumentException("leakIntervalMs out of range: " + leakIntervalMs);
        }
    }
}
