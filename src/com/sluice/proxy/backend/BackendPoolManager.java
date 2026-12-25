package com.sluice.proxy.backend;

import com.sluice.proxy.config.ConfigSnapshot;
import com.sluice.proxy.protocol.DeadlineInputStream;
import com.sluice.proxy.protocol.HttpLimits;
import com.sluice.proxy.protocol.HttpMessage;
import com.sluice.proxy.protocol.HttpMessageParser;
import com.sluice.proxy.protocol.HttpProtocolException;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Round-robin pool of backends with per-request deadlines, failover rules and HTTP health probes.
 * A backend is DOWN after {@code healthFailures} consecutive failures (probe or connect) and UP again after
 * {@code healthSuccesses} consecutive successful probes. Probes run in parallel, one per backend at a time.
 */
public final class BackendPoolManager implements AutoCloseable {

    /** Raised when no backend could answer. The status is 502, 503 or 504. */
    public static final class ForwardException extends Exception {
        private static final long serialVersionUID = 1L;
        private final int status;

        public ForwardException(int status) {
            super("backend answer " + status, null, false, false);
            this.status = status;
        }

        public int status() {
            return status;
        }
    }

    /** Health and counters of one backend. */
    public record BackendStatus(String address, boolean up, long failures, long forwarded) {}

    private static final Set<String> IDEMPOTENT = Set.of("GET", "HEAD", "OPTIONS", "PUT", "DELETE");
    private static final long TICK_MS = 50;

    /** Health state of one backend. Outcomes of old requests update only the object they were started with. */
    static final class BackendState {
        final String address;
        final String host;
        final int port;
        final AtomicBoolean probing = new AtomicBoolean();
        final AtomicLong failures = new AtomicLong();
        final AtomicLong forwarded = new AtomicLong();
        private volatile boolean up = true;
        private int consecutiveFailures;
        private int consecutiveSuccesses;

        BackendState(String address) {
            this.address = address;
            int colon = address.lastIndexOf(':');
            this.host = address.substring(0, colon);
            this.port = Integer.parseInt(address.substring(colon + 1));
        }

        boolean up() {
            return up;
        }

        synchronized void probeResult(boolean ok, int failureLimit, int successLimit) {
            if (ok) {
                consecutiveFailures = 0;
                consecutiveSuccesses++;
                if (!up && consecutiveSuccesses >= successLimit) {
                    up = true;
                    System.out.println("[Health] " + address + " recovered -> UP");
                }
            } else {
                failures.incrementAndGet();
                consecutiveSuccesses = 0;
                consecutiveFailures++;
                if (up && consecutiveFailures >= failureLimit) {
                    up = false;
                    System.out.println("[Health] " + address + " marked DOWN");
                }
            }
        }

        /** A connection that was never established counts like a failed probe. */
        synchronized void connectFailed(int failureLimit) {
            probeResult(false, failureLimit, Integer.MAX_VALUE);
        }
    }

    /** A request could not be answered by this backend. Status 504 for a timeout, 502 for a broken answer. */
    private static final class AttemptFailed extends Exception {
        private static final long serialVersionUID = 1L;
        final int status;

        AttemptFailed(int status) {
            super(null, null, false, false);
            this.status = status;
        }
    }

    /** The connection to this backend was never established. */
    private static final class ConnectFailed extends Exception {
        private static final long serialVersionUID = 1L;

        ConnectFailed() {
            super(null, null, false, false);
        }
    }

    private final ConcurrentHashMap<String, BackendState> states = new ConcurrentHashMap<>();
    private final AtomicInteger rr = new AtomicInteger();
    private final Object configLock = new Object();
    private final Watchdog watchdog = new Watchdog();
    private final ExecutorService probeExecutor = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "sluice-probe");
        t.setDaemon(true);
        return t;
    });
    private final ScheduledExecutorService ticker = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "sluice-health");
        t.setDaemon(true);
        return t;
    });
    private volatile ConfigSnapshot config;
    private volatile long nextProbeAt;

    public BackendPoolManager(ConfigSnapshot initial) {
        reconfigure(initial);
        nextProbeAt = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(initial.healthIntervalMs());
        ticker.scheduleWithFixedDelay(this::tick, TICK_MS, TICK_MS, TimeUnit.MILLISECONDS);
    }

    /** Applies a new backend list. States of backends that stay are kept. */
    public void reconfigure(ConfigSnapshot cfg) {
        synchronized (configLock) {
            Set<String> wanted = Set.copyOf(cfg.backends());
            states.keySet().removeIf(a -> !wanted.contains(a));
            for (String address : cfg.backends()) {
                states.computeIfAbsent(address, BackendState::new);
            }
            config = cfg;
        }
    }

    /**
     * Forwards the request to healthy backends in round-robin order, under the given config and the absolute
     * deadline (System.nanoTime). Throws {@link ForwardException} with 502, 503 or 504 when no answer is had.
     */
    public HttpMessage forward(HttpMessage request, ConfigSnapshot cfg, long deadlineNanos) throws ForwardException {
        List<String> addresses = cfg.backends();
        int n = addresses.size();
        if (n == 0) {
            throw new ForwardException(503);
        }
        String method = request.getMethod() == null ? "" : request.getMethod().toUpperCase(Locale.ROOT);
        boolean idempotent = IDEMPOTENT.contains(method);
        int start = Math.floorMod(rr.getAndIncrement(), n);
        int lastStatus = 0;
        for (int i = 0; i < n; i++) {
            BackendState s = stateOf(addresses.get((start + i) % n));
            if (!s.up()) {
                continue;
            }
            if (System.nanoTime() >= deadlineNanos) {
                throw new ForwardException(504);
            }
            try {
                return attempt(s, request, cfg, deadlineNanos);
            } catch (ConnectFailed e) {
                s.connectFailed(cfg.healthFailures());
            } catch (AttemptFailed e) {
                lastStatus = e.status;
                if (!idempotent) {
                    throw new ForwardException(e.status);
                }
            }
        }
        throw new ForwardException(lastStatus == 0 ? 503 : lastStatus);
    }

    /** Starts one probe for every backend that has none running. Completes when those probes are done. */
    public CompletableFuture<Void> probeNow() {
        ConfigSnapshot cfg = config;
        List<CompletableFuture<Void>> started = new ArrayList<>();
        for (String address : cfg.backends()) {
            BackendState s = states.get(address);
            if (s == null || !s.probing.compareAndSet(false, true)) {
                continue;
            }
            CompletableFuture<Void> done = new CompletableFuture<>();
            try {
                probeExecutor.execute(() -> {
                    try {
                        probe(s, cfg);
                    } finally {
                        s.probing.set(false);
                        done.complete(null);
                    }
                });
            } catch (RejectedExecutionException e) {
                s.probing.set(false);
                done.complete(null);
            }
            started.add(done);
        }
        return CompletableFuture.allOf(started.toArray(CompletableFuture<?>[]::new));
    }

    /** Current health and counters, in configuration order. */
    public List<BackendStatus> status() {
        List<BackendStatus> out = new ArrayList<>();
        for (String address : config.backends()) {
            BackendState s = states.get(address);
            if (s != null) {
                out.add(new BackendStatus(address, s.up(), s.failures.get(), s.forwarded.get()));
            }
        }
        return out;
    }

    @Override
    public void close() {
        ticker.shutdownNow();
        probeExecutor.shutdownNow();
        try {
            ticker.awaitTermination(2, TimeUnit.SECONDS);
            probeExecutor.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        watchdog.close();
    }

    private void tick() {
        long now = System.nanoTime();
        if (now - nextProbeAt >= 0) {
            nextProbeAt = now + TimeUnit.MILLISECONDS.toNanos(config.healthIntervalMs());
            probeNow();
        }
    }

    /** A removed backend gets a detached state, so its outcome touches nothing that is still in the pool. */
    private BackendState stateOf(String address) {
        BackendState s = states.get(address);
        return s != null ? s : new BackendState(address);
    }

    private HttpMessage attempt(BackendState s, HttpMessage request, ConfigSnapshot cfg, long deadlineNanos)
            throws ConnectFailed, AttemptFailed {
        try (Socket socket = new Socket()) {
            long leftMs = Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime()));
            try {
                socket.connect(new InetSocketAddress(s.host, s.port),
                        (int) Math.min(cfg.connectTimeoutMs(), leftMs));
            } catch (IOException e) {
                throw new ConnectFailed();
            }
            s.forwarded.incrementAndGet();
            byte[] bytes = request.toBytes();
            try {
                Watchdog.Guard guard = watchdog.guard(socket, leftMs);
                try {
                    OutputStream out = socket.getOutputStream();
                    out.write(bytes);
                    out.flush();
                } finally {
                    guard.cancel();
                }
            } catch (IOException e) {
                throw new AttemptFailed(System.nanoTime() >= deadlineNanos ? 504 : 502);
            }
            HttpMessage resp = HttpMessageParser.parseResponse(
                    new BufferedInputStream(new DeadlineInputStream(socket, deadlineNanos, cfg.readTimeoutMs())),
                    HttpLimits.DEFAULT, request.getMethod());
            if (resp == null || resp.getStatusCode() == 408) {
                throw new AttemptFailed(resp == null ? 502 : 504);
            }
            resp.stripHopByHop();
            resp.setHeader("X-Served-By", "backend-" + s.port);
            return resp;
        } catch (HttpProtocolException e) {
            throw new AttemptFailed(e.status() == 408 ? 504 : 502);
        } catch (IOException e) {
            throw new AttemptFailed(System.nanoTime() >= deadlineNanos ? 504 : 502);
        }
    }

    private void probe(BackendState s, ConfigSnapshot cfg) {
        boolean ok = false;
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(cfg.connectTimeoutMs() + cfg.readTimeoutMs());
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(s.host, s.port), cfg.connectTimeoutMs());
            String request = "GET " + cfg.healthPath() + " HTTP/1.1\r\nHost: " + s.address
                    + "\r\nConnection: close\r\n\r\n";
            socket.getOutputStream().write(request.getBytes(StandardCharsets.ISO_8859_1));
            socket.getOutputStream().flush();
            HttpMessage resp = HttpMessageParser.parseResponse(
                    new BufferedInputStream(new DeadlineInputStream(socket, deadline, cfg.readTimeoutMs())),
                    HttpLimits.DEFAULT, "GET");
            ok = resp != null && resp.getStatusCode() / 100 == 2;
        } catch (IOException | RuntimeException e) {
            ok = false;
        }
        s.probeResult(ok, cfg.healthFailures(), cfg.healthSuccesses());
    }
}
