package com.sluice.proxy.cache;

import com.sluice.proxy.config.ProxyConfig;
import com.sluice.proxy.protocol.HttpMessage;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * Thread-safe in-memory HTTP cache with bounded LRU eviction (by entries and by bytes), TTL, Vary and single-flight.
 * Only 200 responses to GET are stored; HEAD may be answered from a stored GET but never fills the cache.
 * Keys are host, target and the request values of the headers named in Vary. Lifetime comes from Cache-Control,
 * Age and the configured TTL, all measured with a monotonic clock. Returned responses are always private copies,
 * and the loader never runs while the lock is held.
 */
public class HttpWebCache {

    @FunctionalInterface
    public interface Loader {
        HttpMessage load() throws Exception;
    }

    public enum Status { HIT, MISS, SHARED, BYPASS }

    public record Result(HttpMessage response, Status status) {}

    private static final Set<String> SAFE_METHODS = Set.of("GET", "HEAD", "OPTIONS", "TRACE");
    private static final int ENTRY_OVERHEAD_BYTES = 64;
    private static final long MAX_DELTA_SECONDS = 9_000_000_000L;

    private final LongSupplier clock;
    private final Object lock = new Object();
    private final LinkedHashMap<String, Entry> store = new LinkedHashMap<>(16, 0.75f, true);
    private final LinkedHashMap<String, String[]> varyIndex = new LinkedHashMap<>(16, 0.75f, true);
    private final HashMap<String, Flight> flights = new HashMap<>();
    private long ttlMillis;
    private int maxEntries;
    private long maxBytes;
    private int maxEntryBytes;
    private long totalBytes;
    private final AtomicLong hits = new AtomicLong();
    private final AtomicLong misses = new AtomicLong();

    public HttpWebCache() {
        this(ProxyConfig.CACHE_TTL_MS, ProxyConfig.CACHE_MAX_ENTRIES);
    }

    public HttpWebCache(long ttlMillis, int maxEntries) {
        this(ttlMillis, maxEntries, ProxyConfig.CACHE_MAX_BYTES, ProxyConfig.CACHE_MAX_ENTRY_BYTES, System::nanoTime);
    }

    public HttpWebCache(long ttlMillis, int maxEntries, long maxBytes, int maxEntryBytes, LongSupplier nanoClock) {
        validate(ttlMillis, maxEntries, maxBytes, maxEntryBytes);
        this.clock = Objects.requireNonNull(nanoClock, "nanoClock");
        this.ttlMillis = ttlMillis;
        this.maxEntries = maxEntries;
        this.maxBytes = maxBytes;
        this.maxEntryBytes = maxEntryBytes;
    }

    /**
     * Answers the request from the cache, or loads it once for every concurrent caller that could share it.
     * A waiter whose leader failed or produced a response that must not be shared calls its own loader.
     *
     * @throws TimeoutException when a waiter has waited timeoutMs for a leader
     */
    public Result fetch(HttpMessage request, Loader loader, long timeoutMs) throws Exception {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(loader, "loader");
        String method = request.getMethod() == null ? "" : request.getMethod().toUpperCase(Locale.ROOT);
        boolean head = method.equals("HEAD");
        if (!(method.equals("GET") || head) || bypasses(request)) {
            try {
                return new Result(loadPrivate(loader), Status.BYPASS);
            } finally {
                if (!SAFE_METHODS.contains(method)) {
                    invalidate(baseKey(request));
                }
            }
        }
        String base = baseKey(request);
        if (head) {
            HttpMessage cached = lookup(request, base);
            if (cached != null) {
                hits.incrementAndGet();
                return new Result(cached, Status.HIT);
            }
            misses.incrementAndGet();
            return new Result(loadPrivate(loader), Status.MISS);
        }

        String key;
        Flight flight;
        boolean leader;
        synchronized (lock) {
            key = variantKey(request, base);
            Entry entry = fresh(key);
            if (entry != null) {
                hits.incrementAndGet();
                return new Result(isolate(entry.response), Status.HIT);
            }
            flight = flights.get(key);
            leader = flight == null;
            if (leader) {
                flight = new Flight();
                flights.put(key, flight);
            }
        }

        if (!leader) {
            return await(flight, timeoutMs, loader);
        }

        HttpMessage snapshot;
        try {
            HttpMessage loaded = loader.load();
            if (loaded == null) {
                throw new IllegalStateException("loader returned no response");
            }
            snapshot = isolate(loaded);
        } catch (Throwable t) {
            release(key, flight);
            throw t;
        }
        misses.incrementAndGet();
        publish(request, base, key, flight, snapshot);
        return new Result(isolate(snapshot), Status.MISS);
    }

    public void reconfigure(long ttlMillis, int maxEntries, long maxBytes, int maxEntryBytes) {
        validate(ttlMillis, maxEntries, maxBytes, maxEntryBytes);
        synchronized (lock) {
            this.ttlMillis = ttlMillis;
            this.maxEntries = maxEntries;
            this.maxBytes = maxBytes;
            this.maxEntryBytes = maxEntryBytes;
            trim();
        }
    }

    public void clear() {
        synchronized (lock) {
            store.clear();
            varyIndex.clear();
            totalBytes = 0;
        }
    }

    public long getHits() {
        return hits.get();
    }

    public long getMisses() {
        return misses.get();
    }

    public int size() {
        synchronized (lock) {
            return store.size();
        }
    }

    public long bytes() {
        synchronized (lock) {
            return totalBytes;
        }
    }

    /** Number of callers currently parked behind a leader. */
    int waiters() {
        synchronized (lock) {
            int n = 0;
            for (Flight f : flights.values()) {
                n += f.waiters.get();
            }
            return n;
        }
    }

    private Result await(Flight flight, long timeoutMs, Loader loader) throws Exception {
        flight.waiters.incrementAndGet();
        boolean released;
        try {
            released = flight.done.await(timeoutMs, TimeUnit.MILLISECONDS);
        } finally {
            flight.waiters.decrementAndGet();
        }
        if (!released) {
            throw new TimeoutException("cache leader did not answer within " + timeoutMs + " ms");
        }
        HttpMessage shared = flight.shared;
        if (shared != null) {
            hits.incrementAndGet();
            return new Result(isolate(shared), Status.SHARED);
        }
        misses.incrementAndGet();
        return new Result(loadPrivate(loader), Status.MISS);
    }

    private void publish(HttpMessage request, String base, String key, Flight flight, HttpMessage snapshot) {
        synchronized (lock) {
            String[] vary = varyNames(snapshot);
            long lifetime = vary == null ? -1 : storableLifetimeNanos(snapshot);
            if (lifetime > 0) {
                flight.shared = vary.length == 0 ? snapshot : null;
                if (flights.get(key) == flight) {
                    store(request, base, vary, snapshot, lifetime);
                }
            }
            if (flights.get(key) == flight) {
                flights.remove(key);
            }
            flight.done.countDown();
        }
    }

    /**
     * Drops every stored variant of a target after a request that may have changed it, whatever the outcome was.
     * Loads already running are detached, so an answer read before the change is not stored after it.
     */
    private void invalidate(String base) {
        synchronized (lock) {
            store.entrySet().removeIf(e -> {
                boolean match = e.getKey().startsWith(base);
                if (match) {
                    totalBytes -= e.getValue().bytes;
                }
                return match;
            });
            varyIndex.remove(base);
            flights.keySet().removeIf(k -> k.startsWith(base));
        }
    }

    private void release(String key, Flight flight) {
        synchronized (lock) {
            if (flights.get(key) == flight) {
                flights.remove(key);
            }
            flight.done.countDown();
        }
    }

    /** Caller holds the lock. */
    private void store(HttpMessage request, String base, String[] vary, HttpMessage snapshot, long lifetime) {
        long bytes = sizeOf(snapshot);
        if (bytes > maxEntryBytes || bytes > maxBytes) {
            return;
        }
        String storeKey = keyFor(request, base, vary);
        Entry old = store.remove(storeKey);
        if (old != null) {
            totalBytes -= old.bytes;
        }
        varyIndex.put(base, vary);
        store.put(storeKey, new Entry(snapshot, clock.getAsLong(), lifetime, bytes));
        totalBytes += bytes;
        trim();
    }

    /** Caller holds the lock. */
    private void trim() {
        while (!store.isEmpty() && (store.size() > maxEntries || totalBytes > maxBytes)) {
            Iterator<Map.Entry<String, Entry>> it = store.entrySet().iterator();
            totalBytes -= it.next().getValue().bytes;
            it.remove();
        }
        Iterator<String> names = varyIndex.keySet().iterator();
        while (varyIndex.size() > maxEntries) {
            names.next();
            names.remove();
        }
    }

    /** Caller holds the lock. Returns the entry when it is still within its lifetime, otherwise drops it. */
    private Entry fresh(String key) {
        Entry entry = store.get(key);
        if (entry == null) {
            return null;
        }
        long age = clock.getAsLong() - entry.storedAtNanos;
        long life = Math.min(entry.lifetimeNanos, ttlNanos());
        if (age >= 0 && age < life) {
            return entry;
        }
        store.remove(key);
        totalBytes -= entry.bytes;
        return null;
    }

    private HttpMessage lookup(HttpMessage request, String base) {
        synchronized (lock) {
            Entry entry = fresh(variantKey(request, base));
            return entry == null ? null : isolate(entry.response);
        }
    }

    /** Caller holds the lock. */
    private String variantKey(HttpMessage request, String base) {
        String[] names = varyIndex.get(base);
        return keyFor(request, base, names == null ? new String[0] : names);
    }

    private static String keyFor(HttpMessage request, String base, String[] vary) {
        StringBuilder key = new StringBuilder(base);
        for (String name : vary) {
            key.append(part(name)).append(part(String.join(",", request.getHeaders(name))));
        }
        return key.toString();
    }

    private static String baseKey(HttpMessage request) {
        String host = request.getHeader("Host");
        String target = request.getPath();
        return part(host == null ? "" : host.trim().toLowerCase(Locale.ROOT)) + part(target == null ? "" : target);
    }

    /** Length-prefixed, so no two different parts can produce the same key. */
    private static String part(String s) {
        return s.length() + ":" + s;
    }

    /** Requests that must neither read nor fill the cache, and must not be shared. */
    private static boolean bypasses(HttpMessage request) {
        if (!request.getHeaders("Authorization").isEmpty() || !request.getHeaders("Cookie").isEmpty()) {
            return true;
        }
        for (String pragma : request.getHeaders("Pragma")) {
            if (pragma.toLowerCase(Locale.ROOT).contains("no-cache")) {
                return true;
            }
        }
        CacheControl cc = CacheControl.parse(request.getHeaders("Cache-Control"));
        return cc == null || cc.has("no-cache") || cc.has("no-store");
    }

    /** Caller holds the lock. Returns -1 when the response must not be stored. */
    private long storableLifetimeNanos(HttpMessage response) {
        if (response.getStatusCode() != 200 || !response.getHeaders("Set-Cookie").isEmpty()) {
            return -1;
        }
        CacheControl cc = CacheControl.parse(response.getHeaders("Cache-Control"));
        if (cc == null || cc.has("no-store") || cc.has("no-cache") || cc.has("private")) {
            return -1;
        }
        Delta sMaxAge = Delta.of(cc.values("s-maxage"));
        Delta maxAge = Delta.of(cc.values("max-age"));
        Delta age = Delta.of(response.getHeaders("Age"));
        if (!sMaxAge.valid || !maxAge.valid || !age.valid) {
            return -1;
        }
        long life = ttlNanos();
        if (sMaxAge.present) {
            life = Math.min(life, sMaxAge.seconds * 1_000_000_000L);
        } else if (maxAge.present) {
            life = Math.min(life, maxAge.seconds * 1_000_000_000L);
        }
        if (age.present) {
            life -= age.seconds * 1_000_000_000L;
        }
        return life > 0 ? life : -1;
    }

    /** Null when Vary contains '*'. Otherwise the sorted, lower-cased names. */
    private static String[] varyNames(HttpMessage response) {
        TreeSet<String> names = new TreeSet<>();
        for (String value : response.getHeaders("Vary")) {
            for (String token : value.split(",")) {
                String name = token.trim().toLowerCase(Locale.ROOT);
                if (name.equals("*")) {
                    return null;
                }
                if (!name.isEmpty()) {
                    names.add(name);
                }
            }
        }
        return names.toArray(new String[0]);
    }

    private long ttlNanos() {
        return ttlMillis >= Long.MAX_VALUE / 1_000_000L ? Long.MAX_VALUE : Math.max(0, ttlMillis) * 1_000_000L;
    }

    private static long sizeOf(HttpMessage response) {
        long size = ENTRY_OVERHEAD_BYTES + response.getBody().length;
        for (Map.Entry<String, String> h : response.headerEntries()) {
            size += h.getKey().length() + h.getValue().length() + 4;
        }
        return size;
    }

    /** A copy that shares no mutable state with the argument, including the body bytes. */
    private static HttpMessage isolate(HttpMessage message) {
        HttpMessage copy = new HttpMessage(message.getStartLine(), Map.of(), message.getBody().clone());
        for (Map.Entry<String, String> h : message.headerEntries()) {
            copy.addHeader(h.getKey(), h.getValue());
        }
        return copy;
    }

    private static HttpMessage loadPrivate(Loader loader) throws Exception {
        HttpMessage loaded = loader.load();
        if (loaded == null) {
            throw new IllegalStateException("loader returned no response");
        }
        return isolate(loaded);
    }

    private static void validate(long ttlMillis, int maxEntries, long maxBytes, int maxEntryBytes) {
        if (ttlMillis < 0) {
            throw new IllegalArgumentException("ttlMillis must not be negative: " + ttlMillis);
        }
        if (maxEntries < 0 || maxBytes < 0 || maxEntryBytes < 0) {
            throw new IllegalArgumentException("entry and byte limits must not be negative");
        }
    }

    private static final class Entry {
        final HttpMessage response;
        final long storedAtNanos;
        final long lifetimeNanos;
        final long bytes;

        Entry(HttpMessage response, long storedAtNanos, long lifetimeNanos, long bytes) {
            this.response = response;
            this.storedAtNanos = storedAtNanos;
            this.lifetimeNanos = lifetimeNanos;
            this.bytes = bytes;
        }
    }

    private static final class Flight {
        final CountDownLatch done = new CountDownLatch(1);
        final AtomicInteger waiters = new AtomicInteger();
        /** Set under the lock before {@code done} is counted down; null when waiters must load for themselves. */
        HttpMessage shared;
    }

    /** Parsed Cache-Control directives. Names are lower-cased; values are unquoted. */
    private static final class CacheControl {
        private final Map<String, List<String>> directives = new HashMap<>();

        /** Null when a quoted string is not closed. */
        static CacheControl parse(List<String> headerValues) {
            CacheControl cc = new CacheControl();
            for (String line : headerValues) {
                List<String> parts = new ArrayList<>();
                StringBuilder cur = new StringBuilder();
                boolean quoted = false;
                for (int i = 0; i < line.length(); i++) {
                    char c = line.charAt(i);
                    if (quoted && c == '\\' && i + 1 < line.length()) {
                        cur.append(c).append(line.charAt(++i));
                        continue;
                    }
                    if (c == '"') {
                        quoted = !quoted;
                    }
                    if (c == ',' && !quoted) {
                        parts.add(cur.toString());
                        cur.setLength(0);
                    } else {
                        cur.append(c);
                    }
                }
                if (quoted) {
                    return null;
                }
                parts.add(cur.toString());
                for (String part : parts) {
                    cc.add(part);
                }
            }
            return cc;
        }

        private void add(String directive) {
            String d = directive.trim();
            if (d.isEmpty()) {
                return;
            }
            int eq = d.indexOf('=');
            String name = (eq < 0 ? d : d.substring(0, eq)).trim().toLowerCase(Locale.ROOT);
            String value = eq < 0 ? "" : unquote(d.substring(eq + 1).trim());
            directives.computeIfAbsent(name, k -> new ArrayList<>()).add(value);
        }

        private static String unquote(String v) {
            if (v.length() < 2 || v.charAt(0) != '"' || v.charAt(v.length() - 1) != '"') {
                return v;
            }
            StringBuilder out = new StringBuilder();
            String inner = v.substring(1, v.length() - 1);
            for (int i = 0; i < inner.length(); i++) {
                char c = inner.charAt(i);
                if (c == '\\' && i + 1 < inner.length()) {
                    out.append(inner.charAt(++i));
                } else {
                    out.append(c);
                }
            }
            return out.toString();
        }

        boolean has(String name) {
            return directives.containsKey(name);
        }

        List<String> values(String name) {
            return directives.getOrDefault(name, List.of());
        }
    }

    /**
     * A delta-seconds value. Absent is valid. A value that is not digits, or that differs between repeats, is invalid.
     */
    private record Delta(boolean present, boolean valid, long seconds) {
        static Delta of(List<String> values) {
            if (values.isEmpty()) {
                return new Delta(false, true, 0L);
            }
            Long first = null;
            for (String raw : values) {
                String v = raw.trim();
                if (v.isEmpty() || !v.chars().allMatch(ch -> ch >= '0' && ch <= '9')) {
                    return new Delta(true, false, 0L);
                }
                long secs = v.length() > 10 ? MAX_DELTA_SECONDS : Long.parseLong(v);
                secs = Math.min(secs, MAX_DELTA_SECONDS);
                if (first != null && first != secs) {
                    return new Delta(true, false, 0L);
                }
                first = secs;
            }
            return new Delta(true, true, first);
        }
    }
}
