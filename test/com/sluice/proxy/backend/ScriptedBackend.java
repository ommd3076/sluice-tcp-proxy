package com.sluice.proxy.backend;

import com.sluice.proxy.protocol.HttpMessage;
import com.sluice.proxy.protocol.HttpMessageParser;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A raw ServerSocket backend on an ephemeral loopback port. The behaviour of each request is a {@link Handler}.
 * {@code /health} probes are answered by {@link Health} mode and counted apart from real requests.
 */
public final class ScriptedBackend implements AutoCloseable {

    /** Handles one real request on its own thread. The handler owns the socket's output. */
    @FunctionalInterface
    public interface Handler {
        void handle(Socket socket, HttpMessage request) throws IOException;
    }

    public enum Health { OK, FAIL, HANG }

    private final ServerSocket server;
    private final Thread acceptor;
    private final ExecutorService workers = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "test-backend-worker");
        t.setDaemon(true);
        return t;
    });
    private final List<HttpMessage> requests = Collections.synchronizedList(new ArrayList<>());
    private final AtomicInteger probes = new AtomicInteger();
    private final AtomicInteger accepted = new AtomicInteger();
    private final AtomicReference<Handler> handler;
    private final AtomicReference<Health> health = new AtomicReference<>(Health.OK);
    private final CountDownLatch released = new CountDownLatch(1);
    private final Set<Socket> open = ConcurrentHashMap.newKeySet();

    public ScriptedBackend(Handler handler) throws IOException {
        this.handler = new AtomicReference<>(handler);
        server = new ServerSocket(0, 64, InetAddress.getLoopbackAddress());
        acceptor = new Thread(this::acceptLoop, "test-backend-accept");
        acceptor.setDaemon(true);
        acceptor.start();
    }

    public int port() {
        return server.getLocalPort();
    }

    public String address() {
        return "127.0.0.1:" + port();
    }

    public void setHandler(Handler h) {
        handler.set(h);
    }

    public void setHealth(Health h) {
        health.set(h);
    }

    /** Real requests only, in arrival order. */
    public List<HttpMessage> requests() {
        synchronized (requests) {
            return List.copyOf(requests);
        }
    }

    public int requestCount() {
        return requests().size();
    }

    public int probeCount() {
        return probes.get();
    }

    public int acceptedCount() {
        return accepted.get();
    }

    private void acceptLoop() {
        while (true) {
            Socket s;
            try {
                s = server.accept();
            } catch (IOException e) {
                return;
            }
            accepted.incrementAndGet();
            open.add(s);
            try {
                workers.execute(() -> {
                    try {
                        serve(s);
                    } finally {
                        open.remove(s);
                    }
                });
            } catch (RuntimeException e) {
                closeQuietly(s);
            }
        }
    }

    private void serve(Socket s) {
        try (s) {
            HttpMessage req = HttpMessageParser.parse(s.getInputStream());
            if (req == null) {
                return;
            }
            if ("/health".equals(req.getPath())) {
                probes.incrementAndGet();
                switch (health.get()) {
                    case OK -> respond(s, 200, "ok");
                    case FAIL -> respond(s, 500, "down");
                    case HANG -> await();
                }
                return;
            }
            requests.add(req);
            handler.get().handle(s, req);
        } catch (IOException | RuntimeException e) {
            // the test has finished with this connection
        }
    }

    private void await() {
        try {
            released.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        released.countDown();
        closeQuietly(server);
        synchronized (open) {
            for (Socket s : open) {
                closeQuietly(s);
            }
        }
        workers.shutdownNow();
        try {
            workers.awaitTermination(5, TimeUnit.SECONDS);
            acceptor.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // ----- handlers -----

    /** Answers with the given status and body. */
    public static Handler respondWith(int status, String body) {
        return (s, req) -> respond(s, status, body);
    }

    /** Answers 200 with the request body, or the path when there is no body. */
    public static Handler echo() {
        return (s, req) -> {
            String body = req.getBody().length > 0 ? req.getBodyAsString() : req.getPath();
            respond(s, 200, body);
        };
    }

    /** Answers 200 after {@code ms}, with the request body. */
    public static Handler slowEcho(long ms) {
        return (s, req) -> {
            sleep(ms);
            respond(s, 200, req.getBody().length > 0 ? req.getBodyAsString() : req.getPath());
        };
    }

    /** Reads the request and closes without an answer. */
    public static Handler closeWithoutAnswer() {
        return (s, req) -> {
        };
    }

    /** Writes bytes that are not an HTTP response. */
    public static Handler malformed() {
        return (s, req) -> {
            OutputStream out = s.getOutputStream();
            out.write("this is not HTTP\r\n\r\n".getBytes(StandardCharsets.ISO_8859_1));
            out.flush();
        };
    }

    /** Reads the request, then sends nothing until the backend is closed. */
    public Handler stallForever() {
        return (s, req) -> await();
    }

    public static void respond(Socket s, int status, String body) throws IOException {
        byte[] b = body.getBytes(StandardCharsets.UTF_8);
        String head = "HTTP/1.1 " + status + " " + reason(status) + "\r\n"
                + "Content-Type: text/plain\r\nContent-Length: " + b.length + "\r\nConnection: close\r\n\r\n";
        OutputStream out = s.getOutputStream();
        out.write(head.getBytes(StandardCharsets.ISO_8859_1));
        out.write(b);
        out.flush();
    }

    private static String reason(int status) {
        return switch (status) {
            case 200 -> "OK";
            case 500 -> "Internal Server Error";
            default -> "Status";
        };
    }

    static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void closeQuietly(Socket s) {
        try {
            s.close();
        } catch (IOException ignored) {
            // already closed
        }
    }

    private static void closeQuietly(ServerSocket s) {
        try {
            s.close();
        } catch (IOException ignored) {
            // already closed
        }
    }
}
