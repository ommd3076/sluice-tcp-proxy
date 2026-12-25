package com.sluice.proxy.config;

import java.util.List;

/**
 * Central configuration constants for the Sluice QoS-Aware HTTP/TCP Proxy.
 * Keeps all network ports, socket timeouts, QoS rates, WFQ weights, and cache
 * limits in one place for easy tuning and viva explanation.
 */
public final class ProxyConfig {

    private ProxyConfig() {
    }

    // Transport Layer (TCP) Listener & Backend Pool
    public static final int PROXY_PORT = 8080;
    public static final List<Integer> BACKEND_PORTS = List.of(9001, 9002, 9003);
    public static final int PROXY_WORKER_THREADS = 24;
    public static final int BACKEND_CONNECT_TIMEOUT_MS = 400;
    public static final int BACKEND_READ_TIMEOUT_MS = 1500;
    public static final int HEARTBEAT_INTERVAL_MS = 2000;

    // QoS Traffic Policing (Token Bucket)
    public static final double TOKEN_BUCKET_CAPACITY = 10.0;
    public static final double TOKEN_REFILL_PER_SEC = 5.0;

    // QoS Traffic Shaping (Leaky Bucket)
    public static final long LEAK_INTERVAL_MS = 15L;

    // QoS Packet Scheduling (Weighted Fair Queueing 4:2:1)
    public static final int WFQ_WEIGHT_HIGH = 4;
    public static final int WFQ_WEIGHT_NORMAL = 2;
    public static final int WFQ_WEIGHT_LOW = 1;
    public static final int WFQ_QUEUE_CAPACITY = 256;

    // Application Layer Web Cache
    public static final long CACHE_TTL_MS = 15_000L;
    public static final int CACHE_MAX_ENTRIES = 128;
    public static final long CACHE_MAX_BYTES = 64L * 1024 * 1024;
    public static final int CACHE_MAX_ENTRY_BYTES = 1024 * 1024;

    // Runtime defaults (ConfigSnapshot.defaults)
    public static final int MAX_CLIENTS = 10_000;
    public static final int REQUEST_TIMEOUT_MS = 5_000;
    public static final int CLIENT_HEAD_TIMEOUT_MS = 10_000;
    public static final int HEALTH_FAILURES = 3;
    public static final int HEALTH_SUCCESSES = 2;
    public static final String HEALTH_PATH = "/health";
    public static final boolean TRUST_CLIENT_ID_HEADER = false;

    // Simulated Backend Work Delay (ms)
    public static final int BACKEND_WORK_DELAY_MS = 35;
}
