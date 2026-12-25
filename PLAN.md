# Sluice: plan to finish the proxy

Approved by Gemini Neon on 2026-12-26. Pure Java, zero dependencies, `javac --release 17`. Keep the 11 classes, their packages,
their names and the lab story (token bucket, leaky bucket, WFQ 4:2:1, TTL cache, failover, `run-demo.ps1`). Fix the inside. New classes are allowed.

## Defects in the current code
- Failover resends any method, so a POST that timed out after reaching a backend can run twice.
- `Transfer-Encoding` is ignored; duplicate or negative `Content-Length` is accepted; EOF inside headers counts as the end of headers.
- `Content-Length` is allocated up front with no cap; the start line has no limit.
- The cache key is the path only; `Set-Cookie`, `Cache-Control`, `Authorization` and `Vary` are ignored.
- Token buckets are never evicted, and `X-Client-ID` is trusted, so changing a header gives a new bucket.
- `future.get()` has no timeout; a task that throws never completes its future and hangs a worker.
- One slow read marks a backend DOWN; a bare TCP connect marks it UP; there is no hysteresis.
- No graceful shutdown. All settings are compile-time constants.
- `run-demo.ps1` stops the launcher process of backend 9002, but the recorded log still shows 9002 serving requests afterwards, so failover was
  not really demonstrated. Find the real process, prove 9002 is dead, and fail the demo if it still answers.

## Behaviour
**Parser.** Limits: start line 8 KB, headers 32 KB and 100 fields, body 8 MB (decoded). Errors map to 400, 408, 413, 431, 501, 505.
400 for: `Transfer-Encoding` with `Content-Length`; repeated `Content-Length` (even when equal); signs, spaces or non-digits in it; whitespace before a header colon;
obs-fold; a bare LF or CR in the start line or a header; EOF inside the head; invalid header names; HTTP/1.1 with zero or several `Host`.
501 for a transfer coding other than exactly `chunked`. Chunked is decoded for requests and responses, with chunk extensions ignored and trailers dropped; chunk size overflow is 400.
The body buffer grows as bytes arrive; never allocate from the declared length. A total deadline per request head and body stops slow-drip clients (408), not only a per-read timeout.
Repeated headers must survive (several `Set-Cookie` lines stay separate). Responses to HEAD, and 1xx, 204, 304, have no body. Skip 1xx interim responses. A response without length or chunking is read to EOF.
Hop-by-hop headers, and names listed in `Connection`, are removed in both directions. `Expect: 100-continue` gets `100 Continue`. One request per connection (`Connection: close`) stays.
Header values written by the proxy never contain CR or LF.

**Forwarding.** Another backend is tried only when the connection was never established, or the method is GET, HEAD, OPTIONS, PUT or DELETE. Otherwise 502 (broken) or 504 (timeout).
No healthy backend is 503. Appends `X-Forwarded-For`. Total time per request is bounded; when it runs out the client gets 504, the queued task is cancelled and never sent, and no worker thread leaks.

**Health.** 3 consecutive failures mark DOWN, 2 consecutive successes mark UP (configurable). The probe is a real HTTP GET with a status check. Connect failures and probe failures count; a slow response to one request alone does not mark DOWN at once.

**QoS.** The client key is the socket address. `X-Client-ID` is used only when `trustClientIdHeader` is on (the demo config turns it on). The bucket table is bounded (10,000) and drops only buckets that have refilled completely;
when it is full of active clients, new keys share one overflow bucket. The WFQ is bounded; a full queue answers 503 with `Retry-After`. Cancelled tasks do not use up a class's quota or a pacing slot.

**Cache.** GET only is stored; HEAD may be answered from it. Key: host + target + the values of the headers named in `Vary`. `Vary: *` is not stored.
Not stored: status other than 200, `Set-Cookie`, `Cache-Control` no-store, private or no-cache, requests with `Authorization` or `Cookie`. Request `no-cache` or `no-store` bypasses. `max-age` and `s-maxage` shorten the TTL.
Limits by entries, total bytes and entry size, LRU. Entries are immutable. Time uses `nanoTime`. Single-flight: 50 parallel misses cause 1 backend call; if the leader fails or the response is not cacheable, every waiter is released and served correctly, and no response is shared that must not be shared.

**Shutdown.** Stop accepting, finish requests in flight up to a deadline, then close. Also from a JVM shutdown hook. No thread or socket remains.

## Runtime config and the ACID part
`ConfigSnapshot` is an immutable record with a version: buckets, WFQ weights and capacity, pacing interval, cache limits, timeouts, health thresholds, backends (`host:port` list), trustClientIdHeader.
Readers use one volatile reference; one request uses one snapshot from start to end.

Admin server: separate port, bound to loopback only, off unless `-Dsluice.admin.tokenFile` is given. `Authorization: Bearer`, compared with `MessageDigest.isEqual`. Refuses a token under 32 characters. `Host` must be loopback.
`GET /config` (with `ETag: "<version>"`), `PUT /config` with `If-Match: "<version>"` (428 when missing, 409 on a stale version, 400 with all validation errors), `GET /metrics` as text.

Journal (`config.journal`): magic and format version, then records of length + CRC32C + JSON. The CRC covers the length and the payload.
A change is validated, appended, `force(true)`d, then swapped in, then acknowledged. One lock covers check, append and swap. If the append or force fails, truncate back; if that also fails, refuse further changes.
Startup replays the journal. A torn last record is cut off and the file forced. A bad record with valid data after it, a wrong magic, or a version that does not increase by exactly 1 stops startup with a clear message. An exclusive `FileLock` stops two proxies using one journal.
Compaction past 1 MB: temp file, force, atomic move. The JSON reader and writer are small, strict, and tested.

| Property | Proof |
|---|---|
| Atomicity | A failed append leaves the old config active and the file unchanged. A torn tail is dropped as a whole |
| Consistency | An invalid config is rejected with every error and changes nothing. Corruption in the middle stops startup |
| Isolation | 50 parallel PUTs with the same `If-Match` give exactly 1 success. A request never mixes two configs |
| Durability | A child JVM is killed by force during a PUT stream, at several moments. After restart, every acknowledged version is present and no unacknowledged version replaces it with other content |

Token buckets, queues, cache and health live in memory by design. They are atomic and isolated, not durable, and the README says so.

## Tests
`test/` holds a tiny runner in plain Java (no JUnit): reflection or a list of cases, per-test timeout, exit code 1 on failure, leaked-thread check. Ephemeral ports only, never fixed ones.
Scripts: `scripts/compile.ps1`, `scripts/test.ps1`, `scripts/run-demo.ps1`, plus `scripts/build.sh` and `scripts/test.sh` for Linux. A GitHub Actions workflow runs compile and tests on JDK 17 and 21.
Must exist: parser table with all rejections; request smuggling cases; slow-drip client; 2 GB declared length without allocation; POST never sent twice; failover for GET; token bucket under 32 threads never over-grants;
WFQ ratio exactly 4:2:1 under saturation and no starvation; single-flight; cache rules; health hysteresis; 504 without leaked threads; 100 concurrent clients; shutdown drain; admin auth; the ACID table; mutation checks.

## Out of scope
TLS, HTTP/2, keep-alive, WebSockets, a dashboard, journaling each request.
