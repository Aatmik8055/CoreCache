import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpExchange;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URL;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class BenchmarkRunner {

    private static final int UPSTREAM_MOCK_PORT = 9089;
    private static final int BENCHMARK_PROXY_PORT = 9088;
    private static final String TEST_TARGET_ENDPOINT = "http://localhost:" + UPSTREAM_MOCK_PORT + "/test-endpoint";

    private static void logMessage(String textStr) {
        System.out.println(textStr);
        System.out.flush();
    }

    private static void logFormatted(String formatStr, Object... formatArgs) {
        System.out.printf(formatStr, formatArgs);
        System.out.flush();
    }

    public static void main(String[] cliArgs) throws Exception {
        logMessage("==================================================================");
        logMessage("       CORECACHE HTTP PROXY SERVER BENCHMARK & TEST SUITE        ");
        logMessage("==================================================================");

        // 1. Verify Cache Expiration & LRU Eviction
        testCacheTtlAndLru();

        // 2. Start Mock Upstream Server
        ExecutorService upstreamExecutor = Executors.newFixedThreadPool(8);
        HttpServer upstreamServer = HttpServer.create(new InetSocketAddress(UPSTREAM_MOCK_PORT), 0);
        upstreamServer.createContext("/test-endpoint", new UpstreamHandler());
        upstreamServer.setExecutor(upstreamExecutor);
        upstreamServer.start();
        logMessage("[+] Upstream Server started on port " + UPSTREAM_MOCK_PORT);

        // 3. Start Proxy Server
        HttpCache benchmarkCache = new HttpCache(100, 60_000);
        ProxyServer benchmarkProxy = new ProxyServer(BENCHMARK_PROXY_PORT, benchmarkCache);
        Thread benchmarkThread = new Thread(benchmarkProxy, "CoreCache-Proxy-Benchmark");
        benchmarkThread.setDaemon(true);
        benchmarkThread.start();
        Thread.sleep(500);
        logMessage("[+] Proxy Server started on port " + BENCHMARK_PROXY_PORT);

        try {
            // 4. Latency Verification (Miss vs Hit)
            logMessage("\n--- Latency Comparison (Miss vs Hit) ---");
            
            // Request 1: Cache Miss
            long missStartNanos = System.nanoTime();
            byte[] missPayload = fetchViaProxy(TEST_TARGET_ENDPOINT, BENCHMARK_PROXY_PORT);
            long missLatencyMs = (System.nanoTime() - missStartNanos) / 1_000_000;
            logFormatted("Request #1 (Cache Miss) Latency : %d ms (%d bytes)%n", 
                         missLatencyMs, missPayload != null ? missPayload.length : 0);

            // Requests 2-51: Cache Hits
            int hitSampleLimit = 50;
            long accumulatedHitNanos = 0;
            for (int stepIndex = 0; stepIndex < hitSampleLimit; stepIndex++) {
                long hitStartNanos = System.nanoTime();
                byte[] hitPayload = fetchViaProxy(TEST_TARGET_ENDPOINT, BENCHMARK_PROXY_PORT);
                accumulatedHitNanos += (System.nanoTime() - hitStartNanos);
            }
            double avgHitLatency = (accumulatedHitNanos / (double) hitSampleLimit) / 1_000_000.0;
            logFormatted("Requests #2-#51 (Cache Hits) Avg Latency: %.2f ms%n", avgHitLatency);

            // 5. Throughput Test
            logMessage("\n--- Concurrent Load & Throughput Test ---");
            int totalConcurrentRequests = 200;
            int maxConcurrentThreads = 20;
            ExecutorService clientExecutor = Executors.newFixedThreadPool(maxConcurrentThreads);
            CountDownLatch completionLatch = new CountDownLatch(totalConcurrentRequests);
            AtomicInteger successCounter = new AtomicInteger(0);

            long throughputStartNanos = System.nanoTime();
            for (int stepIndex = 0; stepIndex < totalConcurrentRequests; stepIndex++) {
                clientExecutor.submit(() -> {
                    try {
                        byte[] resultBytes = fetchViaProxy(TEST_TARGET_ENDPOINT, BENCHMARK_PROXY_PORT);
                        if (resultBytes != null && resultBytes.length > 0) {
                            successCounter.incrementAndGet();
                        }
                    } catch (Exception ignored) {
                    } finally {
                        completionLatch.countDown();
                    }
                });
            }

            completionLatch.await(10, TimeUnit.SECONDS);
            long totalThroughputMs = (System.nanoTime() - throughputStartNanos) / 1_000_000;
            clientExecutor.shutdownNow();

            double throughputRps = totalThroughputMs > 0 ? (successCounter.get() * 1000.0) / totalThroughputMs : 0;

            // Output Metrics Table
            logMessage("\n==================================================================");
            logMessage("                      BENCHMARK RESULTS                           ");
            logMessage("==================================================================");
            logFormatted("%-30s : %d%n", "Total Requests Executed", totalConcurrentRequests + hitSampleLimit + 1);
            logFormatted("%-30s : %d%n", "Concurrency Level", maxConcurrentThreads);
            logFormatted("%-30s : %d ms%n", "Cache Miss Latency", missLatencyMs);
            logFormatted("%-30s : %.2f ms%n", "Avg Cache Hit Latency", avgHitLatency);
            logFormatted("%-30s : %d / %d%n", "Successful Requests", successCounter.get(), totalConcurrentRequests);
            logFormatted("%-30s : %.2f req/sec%n", "Throughput", throughputRps);
            logFormatted("%-30s : %d%n", "Cache Hits Recorded", benchmarkCache.getCacheHits());
            logFormatted("%-30s : %d%n", "Cache Misses Recorded", benchmarkCache.getCacheMisses());
            logMessage("==================================================================");

        } finally {
            benchmarkProxy.stop();
            upstreamServer.stop(0);
            upstreamExecutor.shutdownNow();
            logMessage("\n[+] Benchmark teardown completed.");
        }
    }

    private static void testCacheTtlAndLru() throws Exception {
        logMessage("\n--- Cache TTL & LRU Eviction Unit Test ---");
        
        HttpCache ttlCache = new HttpCache(10, 100);
        ttlCache.put("http://test.com/item1", "Payload1".getBytes());
        assert ttlCache.get("http://test.com/item1") != null;
        logMessage("[+] TTL Initial Hit Verified");
        
        Thread.sleep(150);
        assert ttlCache.get("http://test.com/item1") == null;
        logMessage("[+] TTL Expiration Verified");

        HttpCache lruCache = new HttpCache(2, 60_000);
        lruCache.put("http://test.com/a", "A".getBytes());
        lruCache.put("http://test.com/b", "B".getBytes());
        lruCache.get("http://test.com/a");
        lruCache.put("http://test.com/c", "C".getBytes());
        
        assert lruCache.get("http://test.com/a") != null;
        assert lruCache.get("http://test.com/b") == null;
        assert lruCache.get("http://test.com/c") != null;
        logMessage("[+] LRU Eviction Verified");
    }

    private static byte[] fetchViaProxy(String targetUrl, int proxyPort) {
        try {
            URL parsedUrl = new URL(targetUrl);
            HttpURLConnection httpConn = (HttpURLConnection) parsedUrl.openConnection(
                    new java.net.Proxy(java.net.Proxy.Type.HTTP, new InetSocketAddress("localhost", proxyPort))
            );
            httpConn.setConnectTimeout(3000);
            httpConn.setReadTimeout(3000);
            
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
                Thread.sleep(50);
                byte[] samplePayload = "Hello World - Caching Proxy Test Payload!".getBytes();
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
