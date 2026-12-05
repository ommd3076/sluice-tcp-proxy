package com.sluice.proxy.backend;

import com.sluice.proxy.config.ProxyConfig;
import com.sluice.proxy.protocol.HttpMessage;
import com.sluice.proxy.protocol.HttpMessageParser;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Round-robin backend pool with TCP connect/read timeouts, transparent failover,
 * and a 2-second periodic TCP handshake heartbeat for auto-recovery.
 */
public class BackendPoolManager {

    private static final class BackendState {
        final int port;
        volatile boolean healthy = true;

        BackendState(int port) {
            this.port = port;
        }
    }

    private final List<BackendState> backends = new ArrayList<>();
    private final AtomicInteger rrIndex = new AtomicInteger(0);
    private final ScheduledExecutorService heartbeatExec = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "sluice-heartbeat");
        t.setDaemon(true);
        return t;
    });

    public BackendPoolManager() {
        this(ProxyConfig.BACKEND_PORTS);
    }

    public BackendPoolManager(List<Integer> ports) {
        for (int port : ports) {
            backends.add(new BackendState(port));
        }
        heartbeatExec.scheduleAtFixedRate(
                this::runHeartbeat,
                ProxyConfig.HEARTBEAT_INTERVAL_MS,
                ProxyConfig.HEARTBEAT_INTERVAL_MS,
                TimeUnit.MILLISECONDS);
    }

    /**
     * Forwards an HTTP/1.1 request to the next healthy backend using round-robin.
     * On TCP connect/read failure, marks the backend DOWN and retries on the next healthy node.
     */
    public HttpMessage forwardWithFailover(HttpMessage request) {
        int total = backends.size();
        int start = Math.floorMod(rrIndex.getAndIncrement(), total);

        for (int attempt = 0; attempt < total; attempt++) {
            BackendState candidate = backends.get((start + attempt) % total);
            if (!candidate.healthy) {
                continue;
            }
            try {
                HttpMessage resp = sendRawTcp(candidate.port, request);
                if (resp != null) {
                    resp.setHeader("X-Served-By", "backend-" + candidate.port);
                    return resp;
                }
            } catch (IOException e) {
                candidate.healthy = false;
                System.out.println("[Pool] Backend-" + candidate.port + " marked DOWN (" + e.getMessage() + ")");
            }
        }
        return HttpMessage.serviceUnavailable("All backend nodes are currently DOWN");
    }

    private HttpMessage sendRawTcp(int port, HttpMessage request) throws IOException {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", port), ProxyConfig.BACKEND_CONNECT_TIMEOUT_MS);
            socket.setSoTimeout(ProxyConfig.BACKEND_READ_TIMEOUT_MS);
            socket.getOutputStream().write(request.toBytes());
            socket.getOutputStream().flush();
            return HttpMessageParser.parse(socket.getInputStream());
        }
    }

    private void runHeartbeat() {
        for (BackendState b : backends) {
            try (Socket probe = new Socket()) {
                probe.connect(new InetSocketAddress("127.0.0.1", b.port), ProxyConfig.BACKEND_CONNECT_TIMEOUT_MS);
                if (!b.healthy) {
                    b.healthy = true;
                    System.out.println("[Heartbeat] Backend-" + b.port + " recovered -> UP");
                }
            } catch (IOException e) {
                if (b.healthy) {
                    b.healthy = false;
                    System.out.println("[Heartbeat] Backend-" + b.port + " unreachable -> DOWN");
                }
            }
        }
    }

    public void shutdown() {
        heartbeatExec.shutdownNow();
    }
}
