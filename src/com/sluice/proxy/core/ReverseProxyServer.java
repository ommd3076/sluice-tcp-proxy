package com.sluice.proxy.core;

import com.sluice.proxy.backend.BackendPoolManager;
import com.sluice.proxy.backend.Watchdog;
import com.sluice.proxy.cache.HttpWebCache;
import com.sluice.proxy.config.ConfigSnapshot;
import com.sluice.proxy.config.ConfigStore;
import com.sluice.proxy.config.JournalCorruptException;
import com.sluice.proxy.config.ProxyConfig;
import com.sluice.proxy.protocol.DeadlineInputStream;
import com.sluice.proxy.protocol.HttpLimits;
import com.sluice.proxy.protocol.HttpMessage;
import com.sluice.proxy.protocol.HttpMessageParser;
import com.sluice.proxy.protocol.HttpProtocolException;
import com.sluice.proxy.qos.LeakyBucketPacer;
import com.sluice.proxy.qos.TokenBucketLimiter;
import com.sluice.proxy.scheduling.WeightedFairQueueScheduler;
import com.sluice.proxy.scheduling.WeightedFairQueueScheduler.Priority;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.BindException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;

/**
 * Core Sluice Reverse Proxy Server.
 * Pipeline: bounded accept -> HTTP/1.1 parse (deadline) -> token bucket policing -> web cache with single-flight
 * -> WFQ scheduling (4:2:1) -> leaky bucket pacing -> backend pool with deadlines and failover.
 * Each request takes one {@link ConfigSnapshot} at the start; a config update reconfigures every component.
 */
public class ReverseProxyServer implements AutoCloseable {

    static final int MAX_CONNECTIONS = 256;
    private static final int ADMIN_DEFAULT_PORT = 8082;
    private static final int DISCARD_MAX_BYTES = 64 * 1024;
    private static final long DISCARD_MS = 1000;
    private static final long REFUSE_WRITE_MS = 1000;
    private static final long SHUTDOWN_DRAIN_MS = 5000;
    private static final int QUEUED = 0;
    private static final int DISPATCHED = 1;
    private static final int ABANDONED = 2;
    private static final String GATEWAY_TIMEOUT = "backend did not answer in time";

    /** One request waiting for, or running on, a backend. */
    private static final class Task {
        final HttpMessage request;
        final ConfigSnapshot cfg;
        final long deadline;
        final CompletableFuture<HttpMessage> future = new CompletableFuture<>();
        final AtomicInteger state = new AtomicInteger(QUEUED);
        long dispatchSeq;

        Task(HttpMessage request, ConfigSnapshot cfg, long deadline) {
            this.request = request;
            this.cfg = cfg;
            this.deadline = deadline;
        }

        /** A client that gave up never sends its queued task. Once dispatched, the deadline ends it. */
        void abandon(WeightedFairQueueScheduler<Task> scheduler, Priority p) {
            if (state.compareAndSet(QUEUED, ABANDONED)) {
                scheduler.remove(this, p);
            }
        }
    }

    /** One accepted client connection. {@code busy} is guarded by the drain lock. */
    private static final class Conn {
        final Socket socket;
        boolean busy;

        Conn(Socket socket) {
            this.socket = socket;
        }
    }

    private static final class QueueFullException extends Exception {
        private static final long serialVersionUID = 1L;

        QueueFullException() {
            super(null, null, false, false);
        }
    }

    private final ConfigStore store;
    private final TokenBucketLimiter limiter;
    private final LeakyBucketPacer pacer;
    private final WeightedFairQueueScheduler<Task> scheduler;
    private final HttpWebCache cache;
    private final BackendPoolManager pool;
    private final Watchdog watchdog = new Watchdog();
    private final Semaphore permits = new Semaphore(MAX_CONNECTIONS);
    private final Semaphore backendSlots = new Semaphore(ProxyConfig.PROXY_WORKER_THREADS);
    private final Set<Conn> conns = ConcurrentHashMap.newKeySet();
    private final Object drainLock = new Object();
    private final Object lifecycle = new Object();
    private final AtomicLongArray statusCounts = new AtomicLongArray(5);
    private final AtomicLong rateLimited = new AtomicLong();
    private final AtomicLong refused = new AtomicLong();
    private final AtomicLong listenerFailures = new AtomicLong();
    private volatile boolean closing;
    private boolean closed;
    private ServerSocket serverSocket;
    private Thread acceptThread;
    private Thread dispatcher;
    private ExecutorService connections;
    private ExecutorService workers;

    public ReverseProxyServer(ConfigStore store) {
        this.store = Objects.requireNonNull(store, "store");
        ConfigSnapshot c = store.current();
        limiter = new TokenBucketLimiter(c.bucketCapacity(), c.bucketRefillPerSec(), c.maxClients(), System::nanoTime);
        pacer = new LeakyBucketPacer(c.leakIntervalMs());
        scheduler = new WeightedFairQueueScheduler<>(c.queueCapacity(), c.weightHigh(), c.weightNormal(), c.weightLow());
        cache = new HttpWebCache(c.cacheTtlMs(), c.cacheMaxEntries(), c.cacheMaxBytes(), c.cacheMaxEntryBytes(),
                System::nanoTime);
        pool = new BackendPoolManager(c);
        store.onChange(this::apply);
    }

    public static void main(String[] args) throws InterruptedException {
        int port = intProperty("sluice.port", ProxyConfig.PROXY_PORT, 0, 65535);
        int adminPort = intProperty("sluice.admin.port", ADMIN_DEFAULT_PORT, 0, 65535);
        String tokenFile = System.getProperty("sluice.admin.tokenFile");
        String token = null;
        if (tokenFile != null) {
            try {
                token = Files.readString(Path.of(tokenFile), StandardCharsets.UTF_8).trim();
            } catch (IOException | InvalidPathException | SecurityException e) {
                fail("cannot read admin token file " + tokenFile);
            }
            if (token.length() < AdminServer.MIN_TOKEN_LENGTH) {
                fail("admin token must be at least " + AdminServer.MIN_TOKEN_LENGTH + " characters");
            }
        }

        ConfigSnapshot initial = ConfigSnapshot.defaults();
        if (Boolean.getBoolean("sluice.trustClientId")) {
            initial = withTrust(initial, true);
        }
        String journal = System.getProperty("sluice.config.journal");
        ConfigStore store;
        try {
            store = journal == null ? ConfigStore.inMemory(initial) : ConfigStore.open(Path.of(journal), initial);
        } catch (JournalCorruptException e) {
            fail("config journal is corrupt: " + oneLine(e.getMessage()));
            return;
        } catch (IOException | InvalidPathException e) {
            fail("cannot open config journal: " + oneLine(e.getMessage()));
            return;
        }

        ReverseProxyServer server = new ReverseProxyServer(store);
        try {
            server.start(port);
        } catch (BindException e) {
            closeStoreQuietly(store);
            fail("port " + port + " is already in use");
            return;
        } catch (IOException e) {
            closeStoreQuietly(store);
            fail("cannot listen on port " + port + ": " + oneLine(e.getMessage()));
            return;
        }

        AdminServer admin = null;
        if (token != null) {
            admin = new AdminServer(store, server, token, journal != null);
            try {
                admin.start(adminPort);
            } catch (IOException e) {
                server.close();
                closeStoreQuietly(store);
                fail("cannot listen for admin on port " + adminPort + ": " + oneLine(e.getMessage()));
                return;
            }
        }

        AdminServer adminRef = admin;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> shutdown(server, adminRef, store), "sluice-shutdown"));
        System.out.println("[Sluice] ReverseProxyServer listening on TCP port " + server.port()
                + (admin == null ? " (admin off)" : ", admin on 127.0.0.1:" + admin.port())
                + (journal == null ? " (config in memory)" : " (config journal " + journal + ")"));
        new CountDownLatch(1).await();
    }

    /** Binds the proxy on {@code port}; 0 picks a free port. */
    public void start(int port) throws IOException {
        synchronized (lifecycle) {
            if (closed) {
                throw new IllegalStateException("server is closed");
            }
            if (serverSocket != null) {
                throw new IllegalStateException("server is already started");
            }
            ServerSocket listener = new ServerSocket(port, 256);
            serverSocket = listener;
            workers = Executors.newFixedThreadPool(ProxyConfig.PROXY_WORKER_THREADS, daemons("sluice-backend"));
            connections = Executors.newCachedThreadPool(daemons("sluice-client"));
            dispatcher = daemon("sluice-wfq-dispatcher", this::dispatchLoop);
            acceptThread = daemon("sluice-accept", () -> acceptLoop(listener));
            dispatcher.start();
            acceptThread.start();
        }
    }

    public int port() {
        return serverSocket.getLocalPort();
    }

    /** Stops accepting, closes idle connections, lets requests in flight finish for a while, then closes all. */
    public void close() {
        ServerSocket listener;
        synchronized (lifecycle) {
            if (closed) {
                return;
            }
            closed = true;
            listener = serverSocket;
        }
        closing = true;
        closeQuietly(listener);
        joinQuietly(acceptThread, 5000);
        for (Conn c : conns) {
            if (!isBusy(c)) {
                closeQuietly(c.socket);
            }
        }
        awaitIdle(SHUTDOWN_DRAIN_MS);
        for (Conn c : conns) {
            closeQuietly(c.socket);
        }
        scheduler.close();
        if (dispatcher != null) {
            dispatcher.interrupt();
        }
        joinQuietly(dispatcher, 5000);
        if (connections != null) {
            connections.shutdownNow();
            awaitTermination(connections, 5000);
        }
        if (workers != null) {
            workers.shutdownNow();
            awaitTermination(workers, 10_000);
        }
        pool.close();
        watchdog.close();
    }

    // ----- accept and connection handling -----

    private void acceptLoop(ServerSocket listener) {
        while (true) {
            Socket s;
            try {
                s = listener.accept();
            } catch (IOException e) {
                return;
            }
            if (closing) {
                closeQuietly(s);
                return;
            }
            if (!permits.tryAcquire()) {
                refused.incrementAndGet();
                statusCounts.incrementAndGet(4);
                refuse(s);
                continue;
            }
            Conn conn = new Conn(s);
            conns.add(conn);
            try {
                connections.execute(() -> {
                    try {
                        serve(conn);
                    } finally {
                        finish(conn);
                    }
                });
            } catch (RejectedExecutionException e) {
                finish(conn);
                closeQuietly(s);
            }
        }
    }

    /** Over the connection limit: a 503 is written without reading the request. */
    private void refuse(Socket s) {
        try (s) {
            HttpMessage r = HttpMessage.error(503, "too many connections");
            r.setHeader("Retry-After", "1");
            send(s, r.toBytes(), REFUSE_WRITE_MS);
        } catch (IOException ignored) {
            // the client has gone
        }
    }

    private void serve(Conn conn) {
        Socket client = conn.socket;
        try (client) {
            ConfigSnapshot head = store.current();
            InputStream in = new BufferedInputStream(new DeadlineInputStream(client,
                    System.nanoTime() + ms(head.clientHeadTimeoutMs()), head.readTimeoutMs()));
            HttpMessage req;
            try {
                req = HttpMessageParser.parseRequest(in, HttpLimits.DEFAULT, client.getOutputStream());
            } catch (HttpProtocolException e) {
                int status = knownParseStatus(e.status());
                reply(client, HttpMessage.error(status, describeParse(status)), false, head.requestTimeoutMs());
                discard(client);
                return;
            }
            if (req == null) {
                return;
            }
            setBusy(conn, true);
            ConfigSnapshot cfg = store.current();
            handle(client, req, cfg, client.getInetAddress().getHostAddress());
        } catch (IOException e) {
            // client went away or timed out writing; nothing more to send
        } catch (RuntimeException e) {
            System.err.println("[Sluice] connection failed: " + e.getClass().getSimpleName());
        }
    }

    private void handle(Socket client, HttpMessage req, ConfigSnapshot cfg, String addr) throws IOException {
        boolean head = "HEAD".equalsIgnoreCase(req.getMethod());
        long writeMs = cfg.requestTimeoutMs();

        long retryAfter = limiter.tryConsume(clientKey(req, addr, cfg));
        if (retryAfter > 0) {
            rateLimited.incrementAndGet();
            HttpMessage r = HttpMessage.error(429, "rate limit exceeded");
            r.setHeader("Retry-After", String.valueOf(Math.max(1L, retryAfter)));
            reply(client, r, head, writeMs);
            return;
        }

        Priority p = Priority.fromHeader(req.getHeader("X-Priority"));
        long deadline = System.nanoTime() + ms(cfg.requestTimeoutMs());
        HttpWebCache.Result result;
        try {
            result = cache.fetch(req, () -> dispatch(req, addr, p, cfg, deadline), remainingMs(deadline));
        } catch (TimeoutException e) {
            reply(client, HttpMessage.error(504, GATEWAY_TIMEOUT), head, writeMs);
            return;
        } catch (BackendPoolManager.ForwardException e) {
            reply(client, HttpMessage.error(e.status(), describeForward(e.status())), head, writeMs);
            return;
        } catch (QueueFullException e) {
            HttpMessage r = HttpMessage.error(503, "queue is full");
            r.setHeader("Retry-After", "1");
            reply(client, r, head, writeMs);
            return;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            reply(client, HttpMessage.error(503, "proxy is shutting down"), head, writeMs);
            return;
        } catch (Exception e) {
            reply(client, HttpMessage.error(500, "internal error"), head, writeMs);
            return;
        }
        HttpMessage out = result.response();
        out.setHeader("X-Cache", cacheLabel(result.status()));
        out.setHeader("X-QoS-Priority", p.name());
        reply(client, out, head, writeMs);
    }

    /** The cache's loader: queue the request in the WFQ, then wait for its answer until the deadline. */
    private HttpMessage dispatch(HttpMessage req, String addr, Priority p, ConfigSnapshot cfg, long deadline)
            throws Exception {
        Task task = new Task(upstream(req, addr), cfg, deadline);
        if (!scheduler.enqueue(task, p)) {
            throw new QueueFullException();
        }
        try {
            return task.future.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            task.abandon(scheduler, p);
            throw e;
        } catch (InterruptedException e) {
            task.abandon(scheduler, p);
            throw e;
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Error error) {
                throw error;
            }
            if (cause instanceof Exception ex) {
                throw ex;
            }
            throw new BackendPoolManager.ForwardException(502);
        }
    }

    /*
     * Where the queue forms: the dispatcher takes a backend slot before it takes the next task from the WFQ.
     * While every slot is busy, the dispatcher waits and the waiting requests stay in the scheduler, where the
     * 4:2:1 weights decide the order. The workers never have a FIFO of their own, so no weight is bypassed.
     */
    private void dispatchLoop() {
        long dispatched = 0;
        while (true) {
            try {
                backendSlots.acquire();
            } catch (InterruptedException e) {
                return;
            }
            Task task;
            try {
                task = scheduler.dequeue();
            } catch (InterruptedException e) {
                backendSlots.release();
                return;
            }
            if (task == null) {
                backendSlots.release();
                return;
            }
            if (!task.state.compareAndSet(QUEUED, DISPATCHED)) {
                backendSlots.release();
                continue;
            }
            try {
                pacer.pace();
            } catch (InterruptedException e) {
                task.future.completeExceptionally(e);
                backendSlots.release();
                return;
            }
            task.dispatchSeq = ++dispatched;
            try {
                workers.execute(() -> run(task));
            } catch (RejectedExecutionException e) {
                task.future.completeExceptionally(e);
                backendSlots.release();
                return;
            }
        }
    }

    private void run(Task task) {
        try {
            HttpMessage resp = pool.forward(task.request, task.cfg, task.deadline);
            resp.setHeader("X-Dispatch-Seq", String.valueOf(task.dispatchSeq));
            task.future.complete(resp);
        } catch (Throwable t) {
            task.future.completeExceptionally(t);
        } finally {
            backendSlots.release();
        }
    }

    // ----- writing -----

    private void reply(Socket client, HttpMessage resp, boolean omitBody, long writeTimeoutMs) throws IOException {
        int status = resp.getStatusCode();
        if (status >= 100 && status < 600) {
            statusCounts.incrementAndGet(status / 100 - 1);
        }
        send(client, resp.toBytes(omitBody), writeTimeoutMs);
    }

    /** Socket writes have no timeout of their own: the watchdog closes the socket when the time is up. */
    private void send(Socket client, byte[] bytes, long timeoutMs) throws IOException {
        Watchdog.Guard guard = watchdog.guard(client, timeoutMs);
        try {
            OutputStream out = client.getOutputStream();
            out.write(bytes);
            out.flush();
        } finally {
            guard.cancel();
        }
    }

    /** After an error that may leave the request body unread: send FIN, then read a bounded amount for a bounded time. */
    private static void discard(Socket client) {
        try {
            client.shutdownOutput();
            long until = System.nanoTime() + ms(DISCARD_MS);
            byte[] buf = new byte[8192];
            int total = 0;
            InputStream raw = client.getInputStream();
            while (total < DISCARD_MAX_BYTES) {
                long left = until - System.nanoTime();
                if (left <= 0) {
                    break;
                }
                client.setSoTimeout((int) Math.max(1, TimeUnit.NANOSECONDS.toMillis(left)));
                int n = raw.read(buf, 0, buf.length);
                if (n < 0) {
                    break;
                }
                total += n;
            }
        } catch (IOException ignored) {
            // the client closed or stopped sending
        }
    }

    // ----- helpers -----

    private static HttpMessage upstream(HttpMessage req, String addr) {
        HttpMessage up = req.copy();
        up.stripHopByHop();
        up.removeHeader("Expect");
        String prior = String.join(", ", req.getHeaders("X-Forwarded-For"));
        up.setHeader("X-Forwarded-For", prior.isBlank() ? addr : prior.trim() + ", " + addr);
        return up;
    }

    /** Trusted X-Client-ID only when the config says so; otherwise the socket address. */
    static String clientKey(HttpMessage req, String addr, ConfigSnapshot cfg) {
        if (cfg.trustClientIdHeader()) {
            String id = req.getHeader("X-Client-ID");
            if (id != null && !id.isBlank()) {
                return "id:" + id.trim();
            }
        }
        return "addr:" + addr;
    }

    private void apply(ConfigSnapshot c) {
        try {
            limiter.reconfigure(c.bucketCapacity(), c.bucketRefillPerSec(), c.maxClients());
            pacer.reconfigure(c.leakIntervalMs());
            scheduler.reconfigure(c.queueCapacity(), c.weightHigh(), c.weightNormal(), c.weightLow());
            cache.reconfigure(c.cacheTtlMs(), c.cacheMaxEntries(), c.cacheMaxBytes(), c.cacheMaxEntryBytes());
            pool.reconfigure(c);
        } catch (RuntimeException e) {
            listenerFailures.incrementAndGet();
            throw e;
        }
    }

    private void setBusy(Conn conn, boolean busy) {
        synchronized (drainLock) {
            conn.busy = busy;
            drainLock.notifyAll();
        }
    }

    private boolean isBusy(Conn conn) {
        synchronized (drainLock) {
            return conn.busy;
        }
    }

    private void finish(Conn conn) {
        synchronized (drainLock) {
            conns.remove(conn);
            drainLock.notifyAll();
        }
        permits.release();
    }

    private void awaitIdle(long millis) {
        long end = System.nanoTime() + ms(millis);
        synchronized (drainLock) {
            try {
                while (conns.stream().anyMatch(c -> c.busy)) {
                    long left = end - System.nanoTime();
                    if (left <= 0) {
                        return;
                    }
                    drainLock.wait(Math.max(1, TimeUnit.NANOSECONDS.toMillis(left)));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    static long ms(long millis) {
        return TimeUnit.MILLISECONDS.toNanos(millis);
    }

    private static long remainingMs(long deadline) {
        return Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()));
    }

    private static String cacheLabel(HttpWebCache.Status s) {
        return switch (s) {
            case HIT, SHARED -> "HIT";
            case MISS -> "MISS";
            case BYPASS -> "BYPASS";
        };
    }

    private static int knownParseStatus(int status) {
        return switch (status) {
            case 400, 408, 413, 431, 501, 505 -> status;
            default -> 400;
        };
    }

    private static String describeParse(int status) {
        return switch (status) {
            case 408 -> "request was not received in time";
            case 413 -> "request body is too large";
            case 431 -> "request headers are too large";
            case 501 -> "transfer coding is not supported";
            case 505 -> "HTTP version is not supported";
            default -> "malformed request";
        };
    }

    private static String describeForward(int status) {
        return switch (status) {
            case 503 -> "no backend is available";
            case 504 -> GATEWAY_TIMEOUT;
            default -> "backend failed to answer";
        };
    }

    static ConfigSnapshot withTrust(ConfigSnapshot s, boolean trust) {
        return new ConfigSnapshot(s.version(), s.bucketCapacity(), s.bucketRefillPerSec(), s.maxClients(),
                s.leakIntervalMs(), s.weightHigh(), s.weightNormal(), s.weightLow(), s.queueCapacity(),
                s.cacheTtlMs(), s.cacheMaxEntries(), s.cacheMaxBytes(), s.cacheMaxEntryBytes(),
                s.connectTimeoutMs(), s.readTimeoutMs(), s.requestTimeoutMs(), s.clientHeadTimeoutMs(),
                s.healthIntervalMs(), s.healthFailures(), s.healthSuccesses(), s.healthPath(), trust, s.backends());
    }

    private static void shutdown(ReverseProxyServer server, AdminServer admin, ConfigStore store) {
        if (admin != null) {
            admin.close();
        }
        server.close();
        closeStoreQuietly(store);
    }

    private static void closeStoreQuietly(ConfigStore store) {
        try {
            store.close();
        } catch (IOException ignored) {
            // nothing else to do at exit
        }
    }

    private static void fail(String message) {
        System.err.println("sluice: " + message);
        System.exit(2);
    }

    private static String oneLine(String s) {
        return s == null ? "unknown error" : s.replaceAll("\\s+", " ").trim();
    }

    private static int intProperty(String name, int fallback, int min, int max) {
        String raw = System.getProperty(name);
        if (raw == null) {
            return fallback;
        }
        int v;
        try {
            v = Integer.parseInt(raw.trim());
        } catch (NumberFormatException e) {
            fail(name + " must be a number");
            return fallback;
        }
        if (v < min || v > max) {
            fail(name + " must be between " + min + " and " + max);
        }
        return v;
    }

    private static ThreadFactory daemons(String prefix) {
        AtomicInteger n = new AtomicInteger();
        return r -> {
            Thread t = new Thread(r, prefix + "-" + n.incrementAndGet());
            t.setDaemon(true);
            return t;
        };
    }

    private static Thread daemon(String name, Runnable body) {
        Thread t = new Thread(body, name);
        t.setDaemon(true);
        return t;
    }

    private static void closeQuietly(Socket s) {
        if (s == null) {
            return;
        }
        try {
            s.close();
        } catch (IOException ignored) {
            // already closed
        }
    }

    private static void closeQuietly(ServerSocket s) {
        if (s == null) {
            return;
        }
        try {
            s.close();
        } catch (IOException ignored) {
            // already closed
        }
    }

    private static void joinQuietly(Thread t, long millis) {
        if (t == null) {
            return;
        }
        try {
            t.join(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void awaitTermination(ExecutorService e, long millis) {
        try {
            e.awaitTermination(millis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    // ----- package-private accessors for AdminServer and tests -----

    long[] statusCounts() {
        long[] out = new long[5];
        for (int i = 0; i < out.length; i++) {
            out[i] = statusCounts.get(i);
        }
        return out;
    }

    long rateLimited() {
        return rateLimited.get();
    }

    long refused() {
        return refused.get();
    }

    long listenerFailures() {
        return listenerFailures.get();
    }

    int queueLength(Priority p) {
        return scheduler.size(p);
    }

    HttpWebCache cache() {
        return cache;
    }

    BackendPoolManager pool() {
        return pool;
    }
}
