package com.sluice.proxy.test;

import com.sluice.proxy.config.ProxyConfig;
import com.sluice.proxy.protocol.HttpMessage;
import com.sluice.proxy.protocol.HttpMessageParser;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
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
 * Raw-TCP traffic simulator for the proxy's four lab scenarios:
 * 1. QoS Token Bucket Isolation (200 OK vs 429 Too Many Requests)
 * 2. HTTP Web Caching (X-Cache: MISS then HIT)
 * 3. Weighted Fair Queueing (4:2:1 HIGH/NORMAL/LOW dispatch order, from X-Dispatch-Seq)
 * 4. TCP Socket Timeout Failover (no answer from the dead backend 9002)
 * Each scenario checks its expectations. The process exits 1 when any expectation is not met.
 */
public class TrafficSimulator {

    private static final int PROXY_PORT = Integer.getInteger("sluice.port", ProxyConfig.PROXY_PORT);
    private static final String DEAD_BACKEND = "backend-9002";
    private static int failures;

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

        if (failures > 0) {
            System.out.println("\nTrafficSimulator: " + failures + " expectation(s) NOT met");
            System.exit(1);
        }
        System.out.println("\nTrafficSimulator: all expectations met");
    }

    private static void expect(boolean ok, String message) {
        if (!ok) {
            failures++;
            System.out.println("EXPECTATION FAILED: " + message);
        }
    }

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

        expect(normalOk == 6, "normal-client: all 6 requests 200, got " + normalOk);
        expect(burst429 >= 1, "abusive-client: at least one 429, got " + burst429);
    }

    private static void runScenario2WebCache() throws Exception {
        System.out.println("\n=== SCENARIO 2: HTTP Web Caching (TTL = 15s) ===");
        System.out.println("+-----+---------------+--------+------------+--------------+");
        System.out.println("| Req | Path          | Status | X-Cache    | Latency (ms) |");
        System.out.println("+-----+---------------+--------+------------+--------------+");
        List<String> caches = new ArrayList<>();
        List<Integer> statuses = new ArrayList<>();
        for (int i = 1; i <= 5; i++) {
            long t0 = System.nanoTime();
            HttpMessage r = sendRequest("/api/catalog", "cache-tester", "NORMAL");
            double ms = (System.nanoTime() - t0) / 1_000_000.0;
            caches.add(r.getHeader("X-Cache"));
            statuses.add(r.getStatusCode());
            System.out.printf("| %3d | %-13s | %6d | %-10s | %12.2f |%n",
                    i, "/api/catalog", r.getStatusCode(), r.getHeader("X-Cache"), ms);
        }
        System.out.println("+-----+---------------+--------+------------+--------------+");

        expect(statuses.stream().allMatch(s -> s == 200), "scenario 2: all 200, got " + statuses);
        expect("MISS".equals(caches.get(0)), "scenario 2: first request is MISS, got " + caches.get(0));
        for (int i = 1; i < caches.size(); i++) {
            expect("HIT".equals(caches.get(i)), "scenario 2: request " + (i + 1) + " is HIT, got " + caches.get(i));
        }
    }

    /**
     * Saturates the queue with 14 requests per class, all at once, then reads the order of dispatch from the
     * proxy's X-Dispatch-Seq. The first 28 dispatches of a saturated 4:2:1 WFQ are 16 HIGH, 8 NORMAL, 4 LOW.
     */
    /** Enough requests to keep every class waiting. The first ones leave before the queues are full, so they are skipped. */
    private static final int WFQ_REQUESTS = 120;
    private static final int WFQ_WARM_UP = 14;
    private static final int WFQ_WINDOW = 21;

    private static void runScenario3WfqScheduling() throws Exception {
        System.out.println("\n=== SCENARIO 3: Weighted Fair Queueing (4:2:1) ===");
        ExecutorService exec = Executors.newFixedThreadPool(WFQ_REQUESTS);
        List<Callable<HttpMessage>> tasks = new ArrayList<>();
        String[] priorities = {"HIGH", "NORMAL", "LOW"};
        for (int i = 0; i < WFQ_REQUESTS; i++) {
            final int idx = i;
            final String prio = priorities[i % 3];
            tasks.add(() -> sendRequest("/api/wfq?seq=" + idx, "wfq-client-" + idx, prio));
        }
        List<Future<HttpMessage>> futures = exec.invokeAll(tasks);
        List<HttpMessage> answers = new ArrayList<>();
        for (Future<HttpMessage> f : futures) {
            answers.add(f.get());
        }
        exec.shutdown();

        List<String[]> dispatched = new ArrayList<>();
        int notOk = 0;
        for (HttpMessage r : answers) {
            if (r.getStatusCode() != 200) {
                notOk++;
                continue;
            }
            String seq = r.getHeader("X-Dispatch-Seq");
            String prio = r.getHeader("X-QoS-Priority");
            dispatched.add(new String[] {seq == null ? "0" : seq, prio});
        }
        dispatched.sort(Comparator.comparingLong(a -> Long.parseLong(a[0])));
        List<String> window = dispatched.stream().skip(WFQ_WARM_UP).limit(WFQ_WINDOW).map(a -> a[1]).toList();

        Map<String, Integer> counts = new LinkedHashMap<>();
        counts.put("HIGH", 0);
        counts.put("NORMAL", 0);
        counts.put("LOW", 0);
        for (String p : window) {
            counts.merge(p, 1, Integer::sum);
        }
        System.out.println("Dispatch order with every queue full: " + String.join(" ", window.stream()
                .map(p -> p.substring(0, 1)).toList()));
        System.out.println("+----------+--------+----------------------+----------+");
        System.out.println("| Priority | Weight | Dispatched (of 21)   | Expected |");
        System.out.println("+----------+--------+----------------------+----------+");
        int[] expected = {12, 6, 3};
        int[] weights = {ProxyConfig.WFQ_WEIGHT_HIGH, ProxyConfig.WFQ_WEIGHT_NORMAL, ProxyConfig.WFQ_WEIGHT_LOW};
        int i = 0;
        for (Map.Entry<String, Integer> e : counts.entrySet()) {
            System.out.printf("| %-8s | %6d | %20d | %8d |%n", e.getKey(), weights[i], e.getValue(), expected[i]);
            expect(e.getValue() == expected[i],
                    "scenario 3: " + e.getKey() + " dispatched " + e.getValue() + " of 21, expected " + expected[i]);
            i++;
        }
        System.out.println("+----------+--------+----------------------+----------+");
        expect(notOk == 0, "scenario 3: every request answered 200, " + notOk + " were not");
    }

    private static void runScenario4Failover() throws Exception {
        System.out.println("\n=== SCENARIO 4: TCP Socket Timeout Failover (Backend 9002 DOWN) ===");
        Map<String, Integer> servedBy = new LinkedHashMap<>();
        int okCount = 0;
        int fromDead = 0;
        for (int i = 0; i < 6; i++) {
            HttpMessage r = sendRequest("/api/failover?req=" + i, "failover-client-" + i, "HIGH");
            if (r.getStatusCode() == 200) okCount++;
            String backend = r.getHeader("X-Served-By");
            if (DEAD_BACKEND.equals(backend)) fromDead++;
            servedBy.put(backend, servedBy.getOrDefault(backend, 0) + 1);
        }
        System.out.println("Total Requests: 6 | 200 OK: " + okCount + " | Distribution: " + servedBy);
        expect(okCount == 6, "scenario 4: all 6 requests 200, got " + okCount);
        expect(fromDead == 0, "scenario 4: " + fromDead + " answer(s) came from " + DEAD_BACKEND);
    }
}
