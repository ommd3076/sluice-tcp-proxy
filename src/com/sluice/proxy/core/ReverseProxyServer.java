package com.sluice.proxy.core;

import com.sluice.proxy.backend.BackendPoolManager;
import com.sluice.proxy.cache.HttpWebCache;
import com.sluice.proxy.config.ProxyConfig;
import com.sluice.proxy.protocol.HttpMessage;
import com.sluice.proxy.protocol.HttpMessageParser;
import com.sluice.proxy.qos.LeakyBucketPacer;
import com.sluice.proxy.qos.TokenBucketLimiter;
import com.sluice.proxy.scheduling.WeightedFairQueueScheduler;
import com.sluice.proxy.scheduling.WeightedFairQueueScheduler.Priority;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Core Sluice Reverse Proxy Server on TCP port 8080.
 * Pipeline: Raw TCP Accept -> HTTP/1.1 Parse -> Token Bucket Policing ->
 * Cache Lookup (GET) -> WFQ Scheduling (4:2:1) -> Leaky Bucket Pacing ->
 * Backend Pool Failover.
 */
public class ReverseProxyServer {

    private static final class QueuedRequest {
        final HttpMessage request;
        final Priority priority;
        final CompletableFuture<HttpMessage> future = new CompletableFuture<>();

        QueuedRequest(HttpMessage request, Priority priority) {
            this.request = request;
            this.priority = priority;
        }
    }

    private final TokenBucketLimiter tokenLimiter = new TokenBucketLimiter();
    private final LeakyBucketPacer leakyPacer = new LeakyBucketPacer();
    private final WeightedFairQueueScheduler<QueuedRequest> scheduler = new WeightedFairQueueScheduler<>();
    private final HttpWebCache cache = new HttpWebCache();
    private final BackendPoolManager backendPool = new BackendPoolManager();
    private final ExecutorService clientPool = Executors.newFixedThreadPool(ProxyConfig.PROXY_WORKER_THREADS);
    private final ExecutorService backendDispatchPool = Executors.newFixedThreadPool(ProxyConfig.PROXY_WORKER_THREADS);

    public static void main(String[] args) throws IOException {
        new ReverseProxyServer().start();
    }

    public void start() throws IOException {
        Thread dispatcher = new Thread(this::dispatchLoop, "sluice-wfq-dispatcher");
        dispatcher.setDaemon(true);
        dispatcher.start();

        int port = Integer.getInteger("sluice.port", ProxyConfig.PROXY_PORT);
        try (ServerSocket server = new ServerSocket(port)) {
            System.out.println("[Sluice] ReverseProxyServer listening on TCP port " + port);
            while (true) {
                Socket client = server.accept();
                clientPool.submit(() -> handleClient(client));
            }
        } finally {
            backendPool.shutdown();
            clientPool.shutdownNow();
            backendDispatchPool.shutdownNow();
        }
    }

    private void handleClient(Socket client) {
        try (client) {
            client.setSoTimeout(ProxyConfig.BACKEND_READ_TIMEOUT_MS * 2);
            HttpMessage req = HttpMessageParser.parse(client.getInputStream());
            if (req == null || req.getMethod() == null || req.getPath() == null) {
                writeResponse(client, HttpMessage.badRequest("Malformed HTTP/1.1 start line"));
                return;
            }

            String clientId = req.getHeader("X-Client-ID");
            if (clientId == null || clientId.isBlank()) {
                clientId = client.getInetAddress().getHostAddress();
            }

            // 1. QoS Token Bucket Policing
            long retryAfter = tokenLimiter.tryConsume(clientId);
            if (retryAfter > 0) {
                writeResponse(client, HttpMessage.tooManyRequests(retryAfter, clientId));
                return;
            }

            Priority priority = Priority.fromHeader(req.getHeader("X-Priority"));

            // 2. Web Cache Lookup for GET requests
            if ("GET".equalsIgnoreCase(req.getMethod())) {
                HttpMessage cached = cache.get(req.getPath());
                if (cached != null) {
                    cached.setHeader("X-Cache", "HIT");
                    cached.setHeader("X-QoS-Priority", priority.name());
                    writeResponse(client, cached);
                    return;
                }
            }

            // 3. Enqueue into Weighted Fair Queueing (WFQ) Scheduler
            QueuedRequest task = new QueuedRequest(req, priority);
            if (!scheduler.enqueue(task, priority)) {
                writeResponse(client, HttpMessage.serviceUnavailable("QoS queue capacity exceeded"));
                return;
            }

            HttpMessage resp = task.future.get();
            resp.setHeader("X-Cache", "MISS");
            resp.setHeader("X-QoS-Priority", priority.name());
            writeResponse(client, resp);
        } catch (Exception e) {
            try {
                writeResponse(client, HttpMessage.serviceUnavailable(e.getMessage()));
            } catch (IOException ignored) {
            }
        }
    }

    private void dispatchLoop() {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                QueuedRequest task = scheduler.dequeue();
                // 4. Outbound Leaky Bucket Pacing
                leakyPacer.pace();
                backendDispatchPool.submit(() -> {
                    HttpMessage resp = backendPool.forwardWithFailover(task.request);
                    if ("GET".equalsIgnoreCase(task.request.getMethod()) && resp.getStatusCode() == 200) {
                        cache.put(task.request.getPath(), resp);
                    }
                    task.future.complete(resp);
                });
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    private static void writeResponse(Socket client, HttpMessage resp) throws IOException {
        client.getOutputStream().write(resp.toBytes());
        client.getOutputStream().flush();
    }
}
