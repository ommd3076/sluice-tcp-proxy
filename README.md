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

## Architecture Flow

```text
Client (Raw TCP)
  │
  ▼
ReverseProxyServer (:8080)
  ├──► HttpMessageParser (HTTP/1.1 start-line, headers, Content-Length)
  ├──► TokenBucketLimiter (Per-client policing -> 429 + Retry-After)
  ├──► HttpWebCache (GET 15s TTL -> X-Cache: HIT | MISS)
  ├──► WeightedFairQueueScheduler (HIGH:4, NORMAL:2, LOW:1)
  ├──► LeakyBucketPacer (Fixed-interval outbound shaping)
  └──► BackendPoolManager (Round-robin + SO_TIMEOUT + 2s heartbeat)
          ├──► BackendNode (:9001)
          ├──► BackendNode (:9002)
          └──► BackendNode (:9003)
```

## Windows Compile & Run Commands

```powershell
# Compile all 11 classes into out/
.\scripts\compile.ps1

# Run full 4-scenario automated demo (auto-cleans all Java processes)
.\scripts\run-demo.ps1
```

## Verified Execution Logs (`scripts/run-demo.ps1`)

```text
[compile.ps1] Compiling 11 Java files into out/...
[compile.ps1] Compilation succeeded.
[run-demo.ps1] Starting BackendNode 9001, 9002, 9003...
[Backend-9001] Listening on TCP port 9001
[Backend-9002] Listening on TCP port 9002
[Backend-9003] Listening on TCP port 9003
[run-demo.ps1] Port 8080 is in use on this host; using port 8081 for demo.
[run-demo.ps1] Starting ReverseProxyServer on port 8081...
[Sluice] ReverseProxyServer listening on TCP port 8081
[run-demo.ps1] Running Scenarios 1, 2, and 3...

=== SCENARIO 1: QoS Token Bucket Isolation ===
+-----------------+-------+--------+--------+-------------+
| Client          | Total | 200 OK | 429    | Retry-After |
+-----------------+-------+--------+--------+-------------+
| normal-client   |     6 |      6 |      0 | -           |
| abusive-client  |    18 |     12 |      6 | 1s          |
+-----------------+-------+--------+--------+-------------+

=== SCENARIO 2: HTTP Web Caching (TTL = 15s) ===
+-----+---------------+--------+------------+--------------+
| Req | Path          | Status | X-Cache    | Latency (ms) |
+-----+---------------+--------+------------+--------------+
|   1 | /api/catalog  |    200 | MISS       |        42.79 |
|   2 | /api/catalog  |    200 | HIT        |         1.43 |
|   3 | /api/catalog  |    200 | HIT        |         1.37 |
|   4 | /api/catalog  |    200 | HIT        |         1.51 |
|   5 | /api/catalog  |    200 | HIT        |         1.70 |
+-----+---------------+--------+------------+--------------+

=== SCENARIO 3: Weighted Fair Queueing (4:2:1) ===
+----------+--------+------------+
| Priority | Weight | 200 OK Cnt |
+----------+--------+------------+
| HIGH     |      4 |          6 |
| NORMAL   |      2 |          6 |
| LOW      |      1 |          6 |
+----------+--------+------------+

[run-demo.ps1] Stopping BackendNode 9002 to simulate mid-flight crash...
[run-demo.ps1] Running Scenario 4 (Failover)...

=== SCENARIO 4: TCP Socket Timeout Failover (Backend 9002 DOWN) ===
Total Requests: 6 | 200 OK: 6 | Distribution: {backend-9002=2, backend-9003=2, backend-9001=2}

[run-demo.ps1] All 4 scenarios completed.
[run-demo.ps1] Cleaning up spawned Java processes...
```
