package com.sluice.proxy.backend;

import com.sluice.proxy.config.ConfigSnapshot;
import com.sluice.proxy.protocol.HttpLimits;
import com.sluice.proxy.protocol.HttpMessage;
import com.sluice.proxy.protocol.HttpMessageParser;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;

/** Config builder and raw HTTP client used by the proxy test suites. */
public final class Fixtures {

    private Fixtures() {
    }

    /** Mutable builder: every field has a valid default for a fast local test. */
    public static final class Cfg {
        public List<String> backends = List.of();
        public double capacity = 1000;
        public double refill = 1000;
        public int maxClients = 10_000;
        public long leakMs = 1;
        public int weightHigh = 4;
        public int weightNormal = 2;
        public int weightLow = 1;
        public int queueCapacity = 256;
        public long cacheTtlMs = 15_000;
        public int cacheMaxEntries = 128;
        public long cacheMaxBytes = 64L << 20;
        public int cacheMaxEntryBytes = 1 << 20;
        public int connectTimeoutMs = 500;
        public int readTimeoutMs = 2000;
        public int requestTimeoutMs = 3000;
        public int clientHeadTimeoutMs = 3000;
        public int healthIntervalMs = 600_000;
        public int healthFailures = 3;
        public int healthSuccesses = 2;
        public String healthPath = "/health";
        public boolean trustClientId = false;

        public Cfg(String... backends) {
            this.backends = List.of(backends);
        }

        public ConfigSnapshot build() {
            return new ConfigSnapshot(0, capacity, refill, maxClients, leakMs, weightHigh, weightNormal, weightLow,
                    queueCapacity, cacheTtlMs, cacheMaxEntries, cacheMaxBytes, cacheMaxEntryBytes,
                    connectTimeoutMs, readTimeoutMs, requestTimeoutMs, clientHeadTimeoutMs, healthIntervalMs,
                    healthFailures, healthSuccesses, healthPath, trustClientId, backends);
        }
    }

    /** Sends raw request bytes and parses the response. The method is taken from the request line. */
    public static HttpMessage raw(int port, String rawRequest) throws IOException {
        String method = rawRequest.substring(0, rawRequest.indexOf(' '));
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress("127.0.0.1", port), 2000);
            s.setSoTimeout(10_000);
            OutputStream out = s.getOutputStream();
            out.write(rawRequest.getBytes(StandardCharsets.ISO_8859_1));
            out.flush();
            return HttpMessageParser.parseResponse(s.getInputStream(), HttpLimits.DEFAULT, method);
        }
    }

    /** A plain GET with Host and Connection close. */
    public static HttpMessage get(int port, String target, String... extraHeaderLines) throws IOException {
        StringBuilder sb = new StringBuilder("GET " + target + " HTTP/1.1\r\nHost: localhost\r\n");
        for (String h : extraHeaderLines) {
            sb.append(h).append("\r\n");
        }
        sb.append("\r\n");
        return raw(port, sb.toString());
    }

    /** A POST with a Content-Length body. */
    public static HttpMessage post(int port, String target, String body, String... extraHeaderLines)
            throws IOException {
        StringBuilder sb = new StringBuilder("POST " + target + " HTTP/1.1\r\nHost: localhost\r\n");
        for (String h : extraHeaderLines) {
            sb.append(h).append("\r\n");
        }
        sb.append("Content-Length: ").append(body.getBytes(StandardCharsets.UTF_8).length).append("\r\n\r\n");
        sb.append(body);
        return raw(port, sb.toString());
    }

    public static String body(HttpMessage m) {
        return m.getBodyAsString();
    }

    public static void closeQuietly(AutoCloseable c) {
        try {
            c.close();
        } catch (Exception ignored) {
            // already closed
        }
    }
}
