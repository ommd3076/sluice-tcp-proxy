# Sluice

A QoS-aware HTTP/1.1 reverse proxy in plain Java, built directly on TCP sockets. It limits abusive clients, sends urgent requests first without starving the rest, caches responses, and keeps working when a backend dies. Its settings can be changed while it runs, and a change that was acknowledged survives a crash.

Java 17 or newer. No dependencies, not even for tests. It began as a Computer Networks lab project (open-ended experiment).

## Try it

```powershell
.\scripts\run-demo.ps1     # 3 backends, the proxy and 4 scenarios; exits 1 if any expectation fails
.\scripts\test.ps1         # 242 tests
```

On Linux or macOS: `bash scripts/test.sh`. The demo script is for Windows.

## How a request moves through it

```text
client
  |  HttpMessageParser            strict HTTP/1.1; bad or oversized input gets 400, 408, 413, 431, 501 or 505
  |  TokenBucketLimiter           one bucket per client address; empty bucket gets 429 with Retry-After
  |  HttpWebCache                 fresh copy: answered here. 50 equal misses cause 1 backend call
  |  WeightedFairQueueScheduler   HIGH : NORMAL : LOW = 4 : 2 : 1 (X-Priority header); full queue gets 503
  |  LeakyBucketPacer             even spacing between requests sent to backends
  v  BackendPoolManager           round robin, health checks, failover, deadlines (502, 503, 504)
backend 9001, 9002, 9003
```

What it takes care of:

- **A POST is never sent twice.** Another backend is tried only if the connection was never made, or if the method can be repeated safely (GET, HEAD, OPTIONS, PUT, DELETE).
- **Private answers stay private.** Nothing with `Set-Cookie`, `Authorization`, `Cookie`, `private` or `no-store` is cached or shared. `Vary` is respected, and a write to an address drops its cached copy.
- **Clients cannot dodge the limiter.** `X-Client-ID` is ignored unless `trustClientIdHeader` is on. Turn it on only behind something that sets the header itself. The demo does.
- **Ambiguous requests are refused.** `Content-Length` together with `Transfer-Encoding`, repeated lengths and bare line feeds get 400 and never reach a backend.
- **One slow answer does not take a backend out.** It takes 3 failed health checks or connections in a row to mark it down, and 2 good checks to bring it back.

## Run it

```powershell
.\scripts\compile.ps1
java -cp out com.sluice.proxy.backend.BackendNode 9001      # a sample backend; repeat for 9002 and 9003
java "-Dsluice.port=8080" "-Dsluice.config.journal=config.journal" "-Dsluice.admin.tokenFile=admin.token" -cp out com.sluice.proxy.core.ReverseProxyServer
```

| Option | Meaning |
|---|---|
| `sluice.port` | Proxy port, default 8080 |
| `sluice.config.journal` | File that keeps the settings. Without it they live in memory |
| `sluice.admin.tokenFile` | File with a secret of at least 32 characters. Without it the admin port stays off |
| `sluice.admin.port` | Admin port, default 8082, on 127.0.0.1 only |
| `sluice.trustClientId` | `true` accepts `X-Client-ID`, in a new journal or in memory |

A problem at start-up prints one line and exits with code 2.

## Change settings while it runs

```bash
TOKEN=$(cat admin.token)
curl -i -H "Authorization: Bearer $TOKEN" localhost:8082/config > current.txt    # note the ETag, for example "0"
curl -X PUT -H "Authorization: Bearer $TOKEN" -H 'If-Match: "0"' --data-binary @new.json localhost:8082/config
curl -H "Authorization: Bearer $TOKEN" localhost:8082/metrics
```

`PUT` takes the complete JSON document: rate limits, weights, pacing, cache limits, timeouts, health checks and backends. An invalid document gets 400 with every problem listed. If somebody else changed the settings first, you get 409 and nothing is overwritten.

## ACID: what is guaranteed, and what is not

The settings are the only state worth keeping on disk, so they are the only state with full ACID guarantees. Each change is one record (length, CRC32C, JSON) in an append-only journal. It is written, forced to disk, made active, and only then acknowledged.

| Property | Guarantee | Test |
|---|---|---|
| Atomicity | A change happens completely or not at all. An unfinished last record is cut off | Journal cut at every byte offset; failures injected into write, force and truncate |
| Consistency | Invalid settings change nothing. A journal damaged in the middle, or in its only record, stops start-up | One bit flipped at every byte |
| Isolation | Two admins cannot overwrite each other. One request uses one version of the settings from start to end | 50 parallel changes to one version: 1 succeeds, 49 get 409 |
| Durability | An acknowledged change survives a killed process | Child JVMs killed by force during writes and compaction, then restarted |

Token buckets, queues, cache and health live in memory on purpose. They are safe under concurrency and start fresh after a restart. Requests are not logged to disk.

## Limits

- One request per connection. No TLS, HTTP/2 or WebSockets, so put a TLS proxy in front for public use.
- At most 256 client connections at once and no limit per address, so one client can use them all for up to 10 seconds.
- Bodies are held in memory, up to 8 MB each.
- Damage to the very last of several records looks the same as an unfinished write, so that one change is dropped.
- The crash tests kill the process. They do not cut the power, where durability also depends on the disk honouring a forced write. On Windows, Java cannot force a directory entry.

## Files

`protocol` parsing, `qos` token and leaky buckets, `scheduling` fair queue, `cache`, `backend` pool and sample server, `config` settings and journal, `core` proxy and admin server, `test` the traffic simulator. Tests are in `test/`, the locked plan is in [PLAN.md](PLAN.md), and lab notes are in [docs/VIVA_GUIDE.md](docs/VIVA_GUIDE.md).

## 4-Member Team Split (Lab Viva)

| Member | CN Pillar | Owned Classes |
| :--- | :--- | :--- |
| **Member 1** | Application Layer & HTTP/1.1 Framing | `ProxyConfig`, `HttpMessage`, `HttpMessageParser` |
| **Member 2** | QoS Policing & Traffic Shaping | `TokenBucketLimiter`, `LeakyBucketPacer` |
| **Member 3** | QoS Scheduling & Web Caching | `WeightedFairQueueScheduler`, `HttpWebCache` |
| **Member 4** | Transport Layer, Failover & Verification | `BackendNode`, `BackendPoolManager`, `ReverseProxyServer`, `TrafficSimulator` |
