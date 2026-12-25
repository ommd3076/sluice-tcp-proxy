package com.sluice.proxy.backend;

import com.sluice.proxy.config.ProxyConfig;
import com.sluice.proxy.protocol.HttpMessage;
import com.sluice.proxy.protocol.HttpMessageParser;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Instant;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Lightweight raw-TCP HTTP/1.1 backend server.
 * Listens on a configured port (9001, 9002, or 9003), simulates backend work
 * delay, and returns backend identity, request path, and timestamp.
 */
public class BackendNode {

    public static void main(String[] args) throws IOException {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 9001;
        ExecutorService pool = Executors.newFixedThreadPool(16);

        try (ServerSocket server = new ServerSocket(port)) {
            System.out.println("[Backend-" + port + "] Listening on TCP port " + port);
            while (true) {
                Socket client = server.accept();
                pool.submit(() -> handle(client, port));
            }
        }
    }

    private static void handle(Socket client, int port) {
        try (client) {
            client.setSoTimeout(ProxyConfig.BACKEND_READ_TIMEOUT_MS);
            HttpMessage req = HttpMessageParser.parse(client.getInputStream());
            if (req == null) {
                return;
            }
            if (!"/health".equals(req.getPath())) {
                // Simulate backend processing latency so cache speedups are measurable
                Thread.sleep(ProxyConfig.BACKEND_WORK_DELAY_MS);
            }

            String body = String.format(
                    "{\"backend\":\"backend-%d\",\"path\":\"%s\",\"timestamp\":\"%s\"}%n",
                    port, req.getPath(), Instant.now().toString());
            HttpMessage resp = HttpMessage.response(200, "OK", "application/json", body);
            resp.setHeader("X-Served-By", "backend-" + port);
            client.getOutputStream().write(resp.toBytes());
            client.getOutputStream().flush();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException ignored) {
            // Heartbeat probe or closed client socket
        }
    }
}
