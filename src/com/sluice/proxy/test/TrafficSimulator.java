package com.sluice.proxy.test;

import com.sluice.proxy.config.ProxyConfig;
import com.sluice.proxy.protocol.HttpMessage;
import com.sluice.proxy.protocol.HttpMessageParser;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * 4-Scenario Raw-TCP Traffic Simulator for verifying Sluice's CN pillars:
 * 1. QoS Token Bucket Isolation (200 OK vs 429 Too Many Requests)
 * 2. HTTP Web Caching (X-Cache: MISS vs HIT latency)
 * 3. Weighted Fair Queueing (4:2:1 HIGH/NORMAL/LOW dispatch)
 * 4. TCP Socket Timeout Failover (rerouting around dead backend 9002)
 */
public class TrafficSimulator {

    public static void main(String[] args) throws Exception {
        Set<String> scenarios = new HashSet<>();
        if (args.length == 0) {
            scenarios.addAll(List.of("1", "2", "3", "4"));
        } else {
            scenarios.addAll(Arrays.asList(args));
        }

        if (scenarios.contains("1")) runScenario1TokenBucket();
        if (scenarios.contains("2")) runScenario2WebCache();
        if (scenarios.contains("3")) runScenario3WfqScheduling();
        if (scenarios.contains("4")) runScenario4Failover();
    }

    private static final int PROXY_PORT = Integer.getInteger("sluice.port", ProxyConfig.PROXY_PORT);

    private static HttpMessage sendRequest(String path, String clientId, String priority) throws IOException {
        StringBuilder sb = new StringBuilder();
        sb.append("GET ").append(path).append(" HTTP/1.1\r\n");
        sb.append("Host: 127.0.0.1:").append(PROXY_PORT).append("\r\n");
        if (clientId != null) sb.append("X-Client-ID: ").append(clientId).append("\r\n");
        if (priority != null) sb.append("X-Priority: ").append(priority).append("\r\n");
        sb.append("Connection: close\r\n\r\n");

        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress("127.0.0.1", PROXY_PORT), 2000);
            s.setSoTimeout(5000);
            s.getOutputStream().write(sb.toString().getBytes());
            s.getOutputStream().flush();
            return HttpMessageParser.parse(s.getInputStream());
        }
    }

    private static void runScenario1TokenBucket() throws Exception {
        System.out.println("\n=== SCENARIO 1: QoS Token Bucket Isolation ===");
        int normalOk = 0, normal429 = 0;
        for (int i = 0; i < 6; i++) {
            HttpMessage r = sendRequest("/api/normal?i=" + i, "normal-client", "NORMAL");
            if (r.getStatusCode() == 200) normalOk++;
            else if (r.getStatusCode() == 429) normal429++;
        }

        int burstOk = 0, burst429 = 0;
        String lastRetryAfter = "-";
        for (int i = 0; i < 18; i++) {
            HttpMessage r = sendRequest("/api/burst?i=" + i, "abusive-client", "LOW");
            if (r.getStatusCode() == 200) burstOk++;
            else if (r.getStatusCode() == 429) {
                burst429++;
                lastRetryAfter = r.getHeader("Retry-After");
            }
        }

        System.out.println("+-----------------+-------+--------+--------+-------------+");
        System.out.println("| Client          | Total | 200 OK | 429    | Retry-After |");
        System.out.println("+-----------------+-------+--------+--------+-------------+");
        System.out.printf("| %-15s | %5d | %6d | %6d | %-11s |%n", "normal-client", 6, normalOk, normal429, "-");
        System.out.printf("| %-15s | %5d | %6d | %6d | %-11s |%n", "abusive-client", 18, burstOk, burst429, lastRetryAfter + "s");
        System.out.println("+-----------------+-------+--------+--------+-------------+");
    }

    private static void runScenario2WebCache() throws Exception {
        System.out.println("\n=== SCENARIO 2: HTTP Web Caching (TTL = 15s) ===");
        System.out.println("+-----+---------------+--------+------------+--------------+");
        System.out.println("| Req | Path          | Status | X-Cache    | Latency (ms) |");
        System.out.println("+-----+---------------+--------+------------+--------------+");
        for (int i = 1; i <= 5; i++) {
            long t0 = System.nanoTime();
            HttpMessage r = sendRequest("/api/catalog", "cache-tester", "NORMAL");
            double ms = (System.nanoTime() - t0) / 1_000_000.0;
            System.out.printf("| %3d | %-13s | %6d | %-10s | %12.2f |%n",
                    i, "/api/catalog", r.getStatusCode(), r.getHeader("X-Cache"), ms);
        }
        System.out.println("+-----+---------------+--------+------------+--------------+");
    }

    private static void runScenario3WfqScheduling() throws Exception {
        System.out.println("\n=== SCENARIO 3: Weighted Fair Queueing (4:2:1) ===");
        ExecutorService exec = Executors.newFixedThreadPool(12);
        List<Callable<String>> tasks = new ArrayList<>();
        String[] priorities = {"HIGH", "NORMAL", "LOW"};
        for (int i = 0; i < 18; i++) {
            final int idx = i;
            final String prio = priorities[i % 3];
            tasks.add(() -> {
                long t0 = System.nanoTime();
                HttpMessage r = sendRequest("/api/wfq?seq=" + idx, "wfq-client-" + idx, prio);
                double ms = (System.nanoTime() - t0) / 1_000_000.0;
                return prio + ":" + r.getStatusCode() + ":" + String.format("%.2f", ms);
            });
        }

        Map<String, Integer> counts = new LinkedHashMap<>();
        counts.put("HIGH", 0);
        counts.put("NORMAL", 0);
        counts.put("LOW", 0);

        List<Future<String>> results = exec.invokeAll(tasks);
        for (Future<String> f : results) {
            String[] parts = f.get().split(":");
            if ("200".equals(parts[1])) {
                counts.put(parts[0], counts.get(parts[0]) + 1);
            }
        }
        exec.shutdown();

        System.out.println("+----------+--------+------------+");
        System.out.println("| Priority | Weight | 200 OK Cnt |");
        System.out.println("+----------+--------+------------+");
        System.out.printf("| %-8s | %6d | %10d |%n", "HIGH", ProxyConfig.WFQ_WEIGHT_HIGH, counts.get("HIGH"));
        System.out.printf("| %-8s | %6d | %10d |%n", "NORMAL", ProxyConfig.WFQ_WEIGHT_NORMAL, counts.get("NORMAL"));
        System.out.printf("| %-8s | %6d | %10d |%n", "LOW", ProxyConfig.WFQ_WEIGHT_LOW, counts.get("LOW"));
        System.out.println("+----------+--------+------------+");
    }

    private static void runScenario4Failover() throws Exception {
        System.out.println("\n=== SCENARIO 4: TCP Socket Timeout Failover (Backend 9002 DOWN) ===");
        Map<String, Integer> servedBy = new LinkedHashMap<>();
        int okCount = 0;
        for (int i = 0; i < 6; i++) {
            HttpMessage r = sendRequest("/api/failover?req=" + i, "failover-client-" + i, "HIGH");
            if (r.getStatusCode() == 200) okCount++;
            String backend = r.getHeader("X-Served-By");
            servedBy.put(backend, servedBy.getOrDefault(backend, 0) + 1);
        }
        System.out.println("Total Requests: 6 | 200 OK: " + okCount + " | Distribution: " + servedBy);
    }
}
