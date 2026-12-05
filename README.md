# Sluice

**Sluice: QoS-Aware HTTP/TCP Proxy Server with Token Bucket Policing, Weighted Fair Queueing, and Web Caching**

A pure-Java (JDK 17+, zero external dependencies) Computer Networks Lab Open Ended Experiment (OEE) built exclusively on raw TCP sockets (`ServerSocket`, `Socket`, `InputStream`, `OutputStream`).

## Problem Statement

Modern application-layer proxies must protect backend servers from abusive traffic bursts, prioritize latency-sensitive requests without starving background traffic, reduce redundant backend round-trips via caching, and survive backend node crashes transparently. Sluice implements all four capabilities from scratch using raw TCP sockets and manual HTTP/1.1 framing.

## Four CN Syllabus Pillars

1. **Congestion Control & Traffic Shaping (QoS)**
   - **Token Bucket Policing (`TokenBucketLimiter`)**: Per-client rate limiting keyed by `X-Client-ID` (or client IP), using monotonic `System.nanoTime()` refill math. Abusive bursts are rejected immediately with `429 Too Many Requests` and a calculated `Retry-After` header.
   - **Leaky Bucket Shaping (`LeakyBucketPacer`)**: Smooths outbound dispatch rate toward backend nodes using a fixed leak interval.
2. **QoS Packet Scheduling (`WeightedFairQueueScheduler`)**
   - Manages 3 priority queues (`HIGH`, `NORMAL`, `LOW` via `X-Priority`) using a **4:2:1** Weighted Fair Queueing / Deficit Round-Robin cycle so high-priority traffic is protected while `LOW` remains starvation-free.
3. **Transport Layer Socket Programming & Failover (`ReverseProxyServer`, `BackendPoolManager`, `BackendNode`)**
   - Multithreaded `ServerSocket` listener on port `8080`, round-robin selection over backends (`9001`, `9002`, `9003`), `SO_TIMEOUT` + connect timeouts, transparent retry on socket failure, and a 2-second TCP handshake heartbeat for auto-recovery.
4. **Application Layer Protocol Framing & Web Caching (`HttpMessage`, `HttpMessageParser`, `HttpWebCache`)**
   - Manual HTTP/1.1 start-line, header, and `Content-Length` body parsing over raw TCP streams, plus a thread-safe 15-second TTL in-memory `GET` cache injecting `X-Cache: HIT|MISS`, `X-Served-By`, and `X-QoS-Priority`.

## 4-Member Team Split (Lab Viva)

| Member | CN Pillar | Owned Classes |
| :--- | :--- | :--- |
| **Member 1** | Application Layer & HTTP/1.1 Framing | `ProxyConfig`, `HttpMessage`, `HttpMessageParser` |
| **Member 2** | QoS Policing & Traffic Shaping | `TokenBucketLimiter`, `LeakyBucketPacer` |
| **Member 3** | QoS Scheduling & Web Caching | `WeightedFairQueueScheduler`, `HttpWebCache` |
| **Member 4** | Transport Layer, Failover & Verification | `BackendNode`, `BackendPoolManager`, `ReverseProxyServer`, `TrafficSimulator` |
