package com.sluice.proxy.cache;

import com.sluice.proxy.config.ProxyConfig;
import com.sluice.proxy.protocol.HttpMessage;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Thread-safe in-memory TTL web cache for HTTP GET responses.
 * Uses bounded LRU eviction and a 15-second TTL, while tracking live HIT/MISS counters.
 */
public class HttpWebCache {

    private static final class CacheEntry {
        final HttpMessage response;
        final long expiresAtMillis;

        CacheEntry(HttpMessage response, long expiresAtMillis) {
            this.response = response;
            this.expiresAtMillis = expiresAtMillis;
        }
    }

    private final long ttlMillis;
    private final int maxEntries;
    private final Map<String, CacheEntry> store;
    private final AtomicLong hits = new AtomicLong(0);
    private final AtomicLong misses = new AtomicLong(0);

    public HttpWebCache() {
        this(ProxyConfig.CACHE_TTL_MS, ProxyConfig.CACHE_MAX_ENTRIES);
    }

    public HttpWebCache(long ttlMillis, int maxEntries) {
        this.ttlMillis = ttlMillis;
        this.maxEntries = maxEntries;
        this.store = new LinkedHashMap<>(16, 0.75f, true) {
            @Override
            protected boolean removeEldestEntry(Map.Entry<String, CacheEntry> eldest) {
                return size() > HttpWebCache.this.maxEntries;
            }
        };
    }

    public synchronized HttpMessage get(String path) {
        CacheEntry entry = store.get(path);
        if (entry == null) {
            misses.incrementAndGet();
            return null;
        }
        if (System.currentTimeMillis() > entry.expiresAtMillis) {
            store.remove(path);
            misses.incrementAndGet();
            return null;
        }
        hits.incrementAndGet();
        // Return a fresh copy so per-request headers (e.g. X-QoS-Priority) don't mutate cached state
        return new HttpMessage(entry.response.getStartLine(), entry.response.getHeaders(), entry.response.getBody());
    }

    public synchronized void put(String path, HttpMessage response) {
        if (response.getStatusCode() == 200) {
            HttpMessage copy = new HttpMessage(response.getStartLine(), response.getHeaders(), response.getBody());
            store.put(path, new CacheEntry(copy, System.currentTimeMillis() + ttlMillis));
        }
    }

    public long getHits() {
        return hits.get();
    }

    public long getMisses() {
        return misses.get();
    }
}
