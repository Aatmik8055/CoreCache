package com.corecache.proxy;

import com.corecache.proxy.cache.HttpCache;
import com.corecache.proxy.server.ProxyServer;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class BenchmarkRunner {

    private static final int SIMULATED_UPSTREAM_DELAY_MS = 50;
    private static final int JIT_WARMUP_REQUESTS = 200;
    private static final int LATENCY_SAMPLE_REQUESTS = 500;
    private static final int CONCURRENT_BURST_REQUESTS = 500;
    private static final int CONCURRENT_CLIENT_THREADS = 50;

    private static void logMessage(String textStr) {
        System.out.println(textStr);
        System.out.flush();
    }

    private static void logFormatted(String formatStr, Object... formatArgs) {
        System.out.printf(formatStr, formatArgs);
        System.out.flush();
    }

    private static void verify(boolean condition, String failureMessage) {
        if (!condition) {
            throw new AssertionError("Benchmark verification failed: " + failureMessage);
        }
    }

    public static void main(String[] cliArgs) throws Exception {
        logMessage("==================================================================");
        logMessage("       CORECACHE HTTP PROXY SERVER BENCHMARK & STRESS SUITE       ");
        logMessage("==================================================================");

        // 1. Run Unit & Integration Suites first to guarantee correctness
        HttpCacheTest.main(new String[0]);
        ProxyServerIntegrationTest.main(new String[0]);

        // 2. Start Mock Upstream Server (simulated 50 ms network/backend delay)
        int upstreamPort = findFreePort();
        int proxyPort = findFreePort();
        String targetEndpoint = "http://localhost:" + upstreamPort + "/benchmark-payload";

        ExecutorService upstreamExecutor = Executors.newFixedThreadPool(8);
        HttpServer upstreamServer = HttpServer.create(new InetSocketAddress(upstreamPort), 128);
        upstreamServer.createContext("/benchmark-payload", new UpstreamHandler());
        upstreamServer.setExecutor(upstreamExecutor);
        upstreamServer.start();
        logMessage("\n[+] Benchmark Upstream Server started on port " + upstreamPort);

        // 3. Start Proxy Server
        HttpCache benchmarkCache = new HttpCache(100, 60_000, 50L * 1024 * 1024);
        ProxyServer benchmarkProxy = new ProxyServer(proxyPort, benchmarkCache);
        Thread benchmarkThread = new Thread(benchmarkProxy, "CoreCache-Proxy-Benchmark");
        benchmarkThread.setDaemon(true);
        benchmarkThread.start();
        Thread.sleep(300);
        logMessage("[+] Benchmark Proxy Server started on port " + proxyPort);

        try {
            // 4. Cold Cache Miss Latency
            logMessage("\n--- Phase 1: Cold Miss vs Warm Hit Latency (with JIT Warmup) ---");
            long missStartNanos = System.nanoTime();
            byte[] missPayload = fetchViaProxy(targetEndpoint, proxyPort);
            double missLatencyMs = (System.nanoTime() - missStartNanos) / 1_000_000.0;
            verify(missPayload != null && missPayload.length > 0, "Cold cache miss failed");
            logFormatted("Cold Cache Miss Latency         : %.2f ms (%d bytes)%n",
                    missLatencyMs, missPayload.length);

            // 5. JIT Warmup Phase (excluded from recorded percentiles)
            for (int i = 0; i < JIT_WARMUP_REQUESTS; i++) {
                byte[] warm = fetchViaProxy(targetEndpoint, proxyPort);
                verify(warm != null && warm.length == missPayload.length, "Warmup payload mismatch");
            }

            // 6. Measured Cache Hit Latency Distribution (500 samples)
            long[] hitLatenciesNanos = new long[LATENCY_SAMPLE_REQUESTS];
            long totalHitNanos = 0;
            for (int i = 0; i < LATENCY_SAMPLE_REQUESTS; i++) {
                long start = System.nanoTime();
                byte[] hit = fetchViaProxy(targetEndpoint, proxyPort);
                long elapsed = System.nanoTime() - start;
                verify(hit != null && hit.length == missPayload.length, "Cache hit payload mismatch");
                hitLatenciesNanos[i] = elapsed;
                totalHitNanos += elapsed;
            }
            Arrays.sort(hitLatenciesNanos);

            double avgHitMs = (totalHitNanos / (double) LATENCY_SAMPLE_REQUESTS) / 1_000_000.0;
            double minHitMs = hitLatenciesNanos[0] / 1_000_000.0;
            double p50Ms = percentileMs(hitLatenciesNanos, 0.50);
            double p90Ms = percentileMs(hitLatenciesNanos, 0.90);
            double p95Ms = percentileMs(hitLatenciesNanos, 0.95);
            double p99Ms = percentileMs(hitLatenciesNanos, 0.99);
            double maxHitMs = hitLatenciesNanos[LATENCY_SAMPLE_REQUESTS - 1] / 1_000_000.0;
            double speedupFactor = p50Ms > 0 ? missLatencyMs / p50Ms : 0;

            logFormatted("Warm Hit Latency (Avg / Min/Max): %.3f ms / %.3f ms / %.3f ms%n",
                    avgHitMs, minHitMs, maxHitMs);
            logFormatted("Warm Hit Percentiles (p50/p90/p95/p99): %.3f / %.3f / %.3f / %.3f ms%n",
                    p50Ms, p90Ms, p95Ms, p99Ms);

            // 7. High-Concurrency Burst Throughput Test (50 threads, 500 requests)
            logMessage("\n--- Phase 2: Concurrent Burst Load & Throughput Test ---");
            ExecutorService clientExecutor = Executors.newFixedThreadPool(CONCURRENT_CLIENT_THREADS);
            CountDownLatch readyLatch = new CountDownLatch(CONCURRENT_CLIENT_THREADS);
            CountDownLatch startGate = new CountDownLatch(1);
            CountDownLatch completionLatch = new CountDownLatch(CONCURRENT_BURST_REQUESTS);
            AtomicInteger successCounter = new AtomicInteger(0);

            for (int i = 0; i < CONCURRENT_BURST_REQUESTS; i++) {
                clientExecutor.submit(() -> {
                    try {
                        readyLatch.countDown();
                        startGate.await();
                        byte[] resultBytes = fetchViaProxy(targetEndpoint, proxyPort);
                        if (resultBytes != null && resultBytes.length == missPayload.length) {
                            successCounter.incrementAndGet();
                        }
                    } catch (Exception ignored) {
                    } finally {
                        completionLatch.countDown();
                    }
                });
            }

            readyLatch.await(5, TimeUnit.SECONDS);
            long burstStartNanos = System.nanoTime();
            startGate.countDown();
            boolean finished = completionLatch.await(30, TimeUnit.SECONDS);
            long burstElapsedNanos = System.nanoTime() - burstStartNanos;
            clientExecutor.shutdownNow();

            verify(finished, "Concurrent burst test timed out");
            verify(successCounter.get() == CONCURRENT_BURST_REQUESTS,
                    "Expected " + CONCURRENT_BURST_REQUESTS + " successes, got " + successCounter.get());

            double burstDurationMs = burstElapsedNanos / 1_000_000.0;
            double throughputRps = burstDurationMs > 0 ? (successCounter.get() * 1000.0) / burstDurationMs : 0;
            int totalExecuted = 1 + JIT_WARMUP_REQUESTS + LATENCY_SAMPLE_REQUESTS + CONCURRENT_BURST_REQUESTS;

            // Output Metrics Table
            logMessage("\n==================================================================");
            logMessage("                      BENCHMARK RESULTS                           ");
            logMessage("==================================================================");
            logFormatted("%-34s : %d%n", "Total Requests Executed", totalExecuted);
            logFormatted("%-34s : %d Threads%n", "Burst Concurrency Level", CONCURRENT_CLIENT_THREADS);
            logFormatted("%-34s : %.2f ms%n", "Cold Cache Miss Latency", missLatencyMs);
            logFormatted("%-34s : %.3f ms%n", "Warm Cache Hit Latency (Avg)", avgHitMs);
            logFormatted("%-34s : %.3f ms%n", "Warm Cache Hit Latency (p50)", p50Ms);
            logFormatted("%-34s : %.3f ms%n", "Warm Cache Hit Latency (p90)", p90Ms);
            logFormatted("%-34s : %.3f ms%n", "Warm Cache Hit Latency (p95)", p95Ms);
            logFormatted("%-34s : %.3f ms%n", "Warm Cache Hit Latency (p99)", p99Ms);
            logFormatted("%-34s : %.1fx%n", "Latency Speedup (Miss vs p50)", speedupFactor);
            logFormatted("%-34s : %d / %d (100.0%%)%n", "Burst Requests Succeeded",
                    successCounter.get(), CONCURRENT_BURST_REQUESTS);
            logFormatted("%-34s : %.2f ms%n", "Burst Total Duration", burstDurationMs);
            logFormatted("%-34s : %.2f req/sec%n", "Measured Throughput", throughputRps);
            logFormatted("%-34s : %d%n", "Cache Hits Recorded", benchmarkCache.getCacheHits());
            logFormatted("%-34s : %d%n", "Cache Misses Recorded", benchmarkCache.getCacheMisses());
            logFormatted("%-34s : %.2f%%%n", "Cache Hit Ratio", benchmarkCache.getHitRatio());
            logFormatted("%-34s : %d bytes%n", "Cache Memory Footprint", benchmarkCache.getCurrentMemoryBytes());
            logMessage("==================================================================");

        } finally {
            benchmarkProxy.stop();
            upstreamServer.stop(0);
            upstreamExecutor.shutdownNow();
            logMessage("\n[+] Benchmark teardown completed.");
        }
    }

    private static double percentileMs(long[] sortedNanos, double quantile) {
        int index = Math.min(sortedNanos.length - 1, (int) Math.floor(quantile * sortedNanos.length));
        return sortedNanos[index] / 1_000_000.0;
    }

    private static int findFreePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static byte[] fetchViaProxy(String targetUrl, int proxyPort) {
        try {
            URL parsedUrl = new URL(targetUrl);
            HttpURLConnection httpConn = (HttpURLConnection) parsedUrl.openConnection(
                    new Proxy(Proxy.Type.HTTP, new InetSocketAddress("localhost", proxyPort))
            );
            httpConn.setConnectTimeout(5000);
            httpConn.setReadTimeout(5000);

            try (InputStream responseStream = httpConn.getInputStream();
                 ByteArrayOutputStream byteBuffer = new ByteArrayOutputStream()) {
                byte[] chunkBuffer = new byte[4096];
                int bytesRead;
                while ((bytesRead = responseStream.read(chunkBuffer)) != -1) {
                    byteBuffer.write(chunkBuffer, 0, bytesRead);
                }
                return byteBuffer.toByteArray();
            }
        } catch (Exception e) {
            return null;
        }
    }

    static class UpstreamHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) {
            try {
                Thread.sleep(SIMULATED_UPSTREAM_DELAY_MS);
                byte[] samplePayload = "Hello World - CoreCache Caching Proxy Benchmark Payload!"
                        .getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, samplePayload.length);
                try (OutputStream outputStream = exchange.getResponseBody()) {
                    outputStream.write(samplePayload);
                }
            } catch (Exception e) {
                exchange.close();
            }
        }
    }
}
