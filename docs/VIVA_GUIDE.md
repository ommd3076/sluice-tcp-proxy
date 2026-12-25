# Sluice — CN Lab Viva Guide

## End-to-End Packet Flow Across the 11 Core Classes

1. `ProxyConfig` holds all port numbers (`8080`, `9001-9003`), socket timeouts, Token Bucket capacity/rate, Leaky Bucket interval, WFQ weights (`4:2:1`), and cache TTL (`15s`).
2. `ReverseProxyServer` accepts a raw TCP `Socket` on port `8080` and hands it to a worker thread.
3. `HttpMessageParser` reads the CRLF-delimited HTTP/1.1 start line, normalizes headers, and reads `Content-Length` body bytes into an `HttpMessage`.
4. `TokenBucketLimiter` checks the per-client bucket (client IP, or `X-Client-ID` when the config trusts that header). If empty, `ReverseProxyServer` immediately writes `429 Too Many Requests` with `Retry-After`.
5. `HttpWebCache` checks if a `GET` path is cached and unexpired. On `HIT`, it returns immediately with `X-Cache: HIT`.
6. `WeightedFairQueueScheduler` enqueues cache-missed requests into `HIGH`, `NORMAL`, or `LOW` queues and dispatches them in a `4:2:1` Deficit Round-Robin cycle.
7. `LeakyBucketPacer` spaces outbound dispatches by `LEAK_INTERVAL_MS` to smooth bursts.
8. `BackendPoolManager` selects the next healthy `BackendNode` (`9001`, `9002`, `9003`) via round-robin, enforces `SO_TIMEOUT`, and marks a node `DOWN` after 3 failures in a row. It retries on another node only when that cannot run a request twice. An HTTP health check every 2 seconds brings a node back after 2 good answers.
9. `TrafficSimulator` drives all 4 verification scenarios over raw TCP sockets.

## 4-Member Ownership Map

- **Member 1**: `ProxyConfig`, `HttpMessage`, `HttpMessageParser`
- **Member 2**: `TokenBucketLimiter`, `LeakyBucketPacer`
- **Member 3**: `WeightedFairQueueScheduler`, `HttpWebCache`
- **Member 4**: `BackendNode`, `BackendPoolManager`, `ReverseProxyServer`, `TrafficSimulator`

## Likely Faculty Viva Questions

- **Why Token Bucket + Leaky Bucket together?**
  Token Bucket *polices* ingress per client (allowing controlled bursts, rejecting excess with `429`), while Leaky Bucket *shapes* egress toward backends at a smooth rate.
- **How does WFQ prevent starvation of `LOW` priority traffic?**
  In each cycle, `HIGH` gets 4 dispatches, `NORMAL` gets 2, and `LOW` gets 1—so `LOW` always makes progress even under heavy `HIGH` load.
- **How does failover work without external libraries?**
  `BackendPoolManager` uses `Socket.connect(..., timeout)` and `setSoTimeout(...)`. When a connection cannot be made, or a repeatable request fails, it moves on to the next healthy node. A `POST` that already reached a backend is never sent again.
