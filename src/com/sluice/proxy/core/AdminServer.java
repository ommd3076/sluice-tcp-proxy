package com.sluice.proxy.core;

import com.sluice.proxy.backend.BackendPoolManager;
import com.sluice.proxy.backend.Watchdog;
import com.sluice.proxy.config.ConfigException;
import com.sluice.proxy.config.ConfigSnapshot;
import com.sluice.proxy.config.ConfigStore;
import com.sluice.proxy.config.VersionConflictException;
import com.sluice.proxy.protocol.DeadlineInputStream;
import com.sluice.proxy.protocol.HttpLimits;
import com.sluice.proxy.protocol.HttpMessage;
import com.sluice.proxy.protocol.HttpMessageParser;
import com.sluice.proxy.protocol.HttpProtocolException;
import com.sluice.proxy.scheduling.WeightedFairQueueScheduler.Priority;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Runtime config and metrics on a separate port, bound to the loopback address only.
 * Every request needs {@code Authorization: Bearer <token>} and a loopback {@code Host}.
 * GET and PUT on /config, GET on /metrics.
 */
public final class AdminServer implements AutoCloseable {

    public static final int MIN_TOKEN_LENGTH = 32;
    private static final HttpLimits LIMITS = new HttpLimits(8 * 1024, 32 * 1024, 100, 64 * 1024);
    private static final long REQUEST_DEADLINE_MS = 5000;
    private static final long READ_CAP_MS = 2000;
    private static final long WRITE_MS = 5000;

    private final ConfigStore store;
    private final ReverseProxyServer proxy;
    private final byte[] tokenDigest;
    private final boolean durable;
    private final Watchdog watchdog = new Watchdog();
    private ServerSocket listener;
    private Thread acceptor;
    private ExecutorService handlers;

    /**
     * @param durable true when the config store writes a journal, reported to clients as X-Sluice-Durable
     */
    public AdminServer(ConfigStore store, ReverseProxyServer proxy, String token, boolean durable) {
        if (token == null || token.length() < MIN_TOKEN_LENGTH) {
            throw new IllegalArgumentException("admin token must be at least " + MIN_TOKEN_LENGTH + " characters");
        }
        this.store = store;
        this.proxy = proxy;
        this.tokenDigest = sha256(token.getBytes(StandardCharsets.UTF_8));
        this.durable = durable;
    }

    /** Binds 127.0.0.1 on {@code port}; 0 picks a free port. */
    public synchronized void start(int port) throws IOException {
        if (listener != null) {
            throw new IllegalStateException("admin server is already started");
        }
        ServerSocket s = new ServerSocket(port, 128, InetAddress.getLoopbackAddress());
        listener = s;
        handlers = Executors.newFixedThreadPool(4, r -> {
            Thread t = new Thread(r, "sluice-admin-handler");
            t.setDaemon(true);
            return t;
        });
        acceptor = new Thread(() -> acceptLoop(s), "sluice-admin-accept");
        acceptor.setDaemon(true);
        acceptor.start();
    }

    public synchronized int port() {
        return listener.getLocalPort();
    }

    public synchronized InetAddress address() {
        return listener.getInetAddress();
    }

    @Override
    public synchronized void close() {
        if (listener == null) {
            return;
        }
        try {
            listener.close();
        } catch (IOException ignored) {
            // already closed
        }
        try {
            acceptor.join(5000);
            handlers.shutdownNow();
            handlers.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        watchdog.close();
        listener = null;
    }

    private void acceptLoop(ServerSocket s) {
        while (true) {
            Socket client;
            try {
                client = s.accept();
            } catch (IOException e) {
                return;
            }
            try {
                handlers.execute(() -> handle(client));
            } catch (RejectedExecutionException e) {
                closeQuietly(client);
                return;
            }
        }
    }

    private void handle(Socket client) {
        try (client) {
            InputStream in = new BufferedInputStream(new DeadlineInputStream(client,
                    System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(REQUEST_DEADLINE_MS), (int) READ_CAP_MS));
            HttpMessage req;
            try {
                req = HttpMessageParser.parseRequest(in, LIMITS, client.getOutputStream());
            } catch (HttpProtocolException e) {
                send(client, HttpMessage.error(e.status() == 408 ? 408 : 400, "request rejected"));
                return;
            }
            if (req == null) {
                return;
            }
            send(client, route(req));
        } catch (IOException | RuntimeException ignored) {
            // the caller went away
        }
    }

    private void send(Socket client, HttpMessage resp) throws IOException {
        Watchdog.Guard guard = watchdog.guard(client, WRITE_MS);
        try {
            OutputStream out = client.getOutputStream();
            out.write(resp.toBytes());
            out.flush();
        } finally {
            guard.cancel();
        }
    }

    private HttpMessage route(HttpMessage req) {
        if (!loopbackHost(req.getHeader("Host"))) {
            return text(403, "Forbidden", "Host must be a loopback name\n");
        }
        if (!authorized(req)) {
            HttpMessage r = text(401, "Unauthorized", "missing or wrong token\n");
            r.addHeader("WWW-Authenticate", "Bearer");
            return r;
        }
        String path = req.getPath() == null ? "" : req.getPath();
        int q = path.indexOf('?');
        if (q >= 0) {
            path = path.substring(0, q);
        }
        String method = req.getMethod() == null ? "" : req.getMethod().toUpperCase(Locale.ROOT);
        switch (path) {
            case "/config" -> {
                if (method.equals("GET")) {
                    return getConfig();
                }
                if (method.equals("PUT")) {
                    return putConfig(req);
                }
                return methodNotAllowed("GET, PUT");
            }
            case "/metrics" -> {
                return method.equals("GET") ? metrics() : methodNotAllowed("GET");
            }
            default -> {
                return text(404, "Not Found", "not found\n");
            }
        }
    }

    private HttpMessage getConfig() {
        ConfigSnapshot c = store.current();
        HttpMessage r = json(200, "OK", c.toJson());
        r.setHeader("ETag", etag(c.version()));
        r.addHeader("X-Sluice-Durable", String.valueOf(durable));
        return r;
    }

    private HttpMessage putConfig(HttpMessage req) {
        String ifMatch = req.getHeader("If-Match");
        if (ifMatch == null) {
            return text(428, "Precondition Required", "If-Match with the current ETag is required\n");
        }
        long expected;
        try {
            String v = ifMatch.trim();
            if (v.length() < 3 || v.charAt(0) != '"' || v.charAt(v.length() - 1) != '"') {
                throw new NumberFormatException();
            }
            expected = Long.parseLong(v.substring(1, v.length() - 1));
        } catch (NumberFormatException e) {
            return text(400, "Bad Request", "If-Match must be a quoted version, for example \"3\"\n");
        }
        String body = req.getBodyAsString();
        try {
            ConfigSnapshot next = store.update(expected, body);
            HttpMessage r = json(200, "OK", next.toJson());
            r.setHeader("ETag", etag(next.version()));
            r.addHeader("X-Sluice-Durable", String.valueOf(durable));
            return r;
        } catch (VersionConflictException e) {
            return text(409, "Conflict", "stale If-Match: current version is " + e.actualVersion() + "\n");
        } catch (ConfigException e) {
            return json(400, "Bad Request", problemsJson(e.problems()));
        } catch (IllegalStateException e) {
            return text(503, "Service Unavailable", "config store is closed\n");
        } catch (IOException e) {
            return text(500, "Internal Server Error", "config could not be stored; nothing changed\n");
        }
    }

    private HttpMessage metrics() {
        StringBuilder sb = new StringBuilder();
        ConfigSnapshot c = store.current();
        sb.append("sluice_config_version ").append(c.version()).append('\n');
        sb.append("sluice_config_durable ").append(durable ? 1 : 0).append('\n');
        long[] counts = proxy.statusCounts();
        for (int i = 0; i < counts.length; i++) {
            sb.append("sluice_requests_total{class=\"").append(i + 1).append("xx\"} ").append(counts[i]).append('\n');
        }
        sb.append("sluice_connections_refused_total ").append(proxy.refused()).append('\n');
        sb.append("sluice_rate_limited_total ").append(proxy.rateLimited()).append('\n');
        sb.append("sluice_cache_hits_total ").append(proxy.cache().getHits()).append('\n');
        sb.append("sluice_cache_misses_total ").append(proxy.cache().getMisses()).append('\n');
        sb.append("sluice_cache_entries ").append(proxy.cache().size()).append('\n');
        sb.append("sluice_cache_bytes ").append(proxy.cache().bytes()).append('\n');
        for (Priority p : Priority.values()) {
            sb.append("sluice_queue_length{class=\"").append(p.name().toLowerCase(Locale.ROOT)).append("\"} ")
                    .append(proxy.queueLength(p)).append('\n');
        }
        List<BackendPoolManager.BackendStatus> backends = proxy.pool().status();
        for (BackendPoolManager.BackendStatus b : backends) {
            sb.append("sluice_backend_up{backend=\"").append(b.address()).append("\"} ")
                    .append(b.up() ? 1 : 0).append('\n');
            sb.append("sluice_backend_failures_total{backend=\"").append(b.address()).append("\"} ")
                    .append(b.failures()).append('\n');
            sb.append("sluice_backend_forwarded_total{backend=\"").append(b.address()).append("\"} ")
                    .append(b.forwarded()).append('\n');
        }
        HttpMessage r = text(200, "OK", sb.toString());
        r.setHeader("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
        return r;
    }

    private static HttpMessage methodNotAllowed(String allow) {
        HttpMessage r = text(405, "Method Not Allowed", "method not allowed\n");
        r.addHeader("Allow", allow);
        return r;
    }

    private boolean authorized(HttpMessage req) {
        String auth = req.getHeader("Authorization");
        if (auth == null || !auth.startsWith("Bearer ")) {
            return false;
        }
        byte[] candidate = sha256(auth.substring(7).trim().getBytes(StandardCharsets.UTF_8));
        return MessageDigest.isEqual(candidate, tokenDigest);
    }

    static boolean loopbackHost(String host) {
        if (host == null) {
            return false;
        }
        String h = host.trim().toLowerCase(Locale.ROOT);
        if (h.startsWith("[")) {
            int end = h.indexOf(']');
            h = end < 0 ? "" : h.substring(1, end);
        } else {
            int colon = h.indexOf(':');
            if (colon >= 0) {
                h = h.substring(0, colon);
            }
        }
        return h.equals("localhost") || h.equals("127.0.0.1") || h.equals("::1");
    }

    private static String etag(long version) {
        return "\"" + version + "\"";
    }

    private static HttpMessage text(int status, String reason, String body) {
        return HttpMessage.response(status, reason, "text/plain; charset=utf-8", body);
    }

    private static HttpMessage json(int status, String reason, String body) {
        return HttpMessage.response(status, reason, "application/json; charset=utf-8", body);
    }

    private static String problemsJson(List<String> problems) {
        StringBuilder sb = new StringBuilder("{\"problems\":[");
        for (int i = 0; i < problems.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(jsonString(problems.get(i)));
        }
        return sb.append("]}").toString();
    }

    private static String jsonString(String s) {
        StringBuilder sb = new StringBuilder("\"");
        for (char c : s.toCharArray()) {
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        return sb.append('"').toString();
    }

    private static byte[] sha256(byte[] in) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(in);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }

    private static void closeQuietly(Socket s) {
        try {
            s.close();
        } catch (IOException ignored) {
            // already closed
        }
    }
}
