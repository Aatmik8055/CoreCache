package com.corecache.proxy;

import com.corecache.proxy.cache.HttpCache;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class HttpCacheTest {

    private static int passedCount = 0;

    private static void verify(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError("Test failed: " + message);
        }
    }

    private static void pass(String testName) {
        passedCount++;
        System.out.println("[PASS] " + testName);
    }

    public static void main(String[] args) throws Exception {
        System.out.println("==================================================================");
        System.out.println("                     HTTPCACHE UNIT TEST SUITE                    ");
        System.out.println("==================================================================");

        testConstructorValidation();
        testTtlExpirationAndPerEntryOverride();
        testLruEvictionOrder();
        testMemoryBoundedEvictionAndReplacement();
        testNullAndClearHandling();
        testConcurrentThreadSafety();

        System.out.println("------------------------------------------------------------------");
        System.out.println("HttpCacheTest Summary: " + passedCount + " / " + passedCount + " tests passed.");
        System.out.println("==================================================================");
    }

    private static void testConstructorValidation() {
        boolean threwCap = false;
        try {
            new HttpCache(-1, 1000);
        } catch (IllegalArgumentException e) {
            threwCap = true;
        }
        verify(threwCap, "Negative maxCapacity must throw IllegalArgumentException");

        boolean threwTtl = false;
        try {
            new HttpCache(10, -1);
        } catch (IllegalArgumentException e) {
            threwTtl = true;
        }
        verify(threwTtl, "Negative defaultTtlMs must throw IllegalArgumentException");

        boolean threwMem = false;
        try {
            new HttpCache(10, 1000, -1);
        } catch (IllegalArgumentException e) {
            threwMem = true;
        }
        verify(threwMem, "Negative maxMemoryBytes must throw IllegalArgumentException");

        pass("testConstructorValidation");
    }

    private static void testTtlExpirationAndPerEntryOverride() throws Exception {
        HttpCache cache = new HttpCache(10, 120);
        cache.put("http://example.com/default", "v1".getBytes(StandardCharsets.UTF_8));
        cache.put("http://example.com/long", "v2".getBytes(StandardCharsets.UTF_8), 600);
        cache.put("http://example.com/zero", "v3".getBytes(StandardCharsets.UTF_8), 0);

        verify(cache.get("http://example.com/zero") == null, "Zero-TTL entry must not be cached");
        verify(cache.get("http://example.com/default") != null, "Default-TTL entry should hit immediately");
        verify(cache.get("http://example.com/long") != null, "Long-TTL entry should hit immediately");

        Thread.sleep(160);
        verify(cache.get("http://example.com/default") == null, "Default-TTL entry should expire after 160ms");
        verify(cache.get("http://example.com/long") != null, "Per-entry 600ms TTL should still be valid");
        pass("testTtlExpirationAndPerEntryOverride");
    }

    private static void testLruEvictionOrder() {
        HttpCache lru = new HttpCache(2, 60_000);
        lru.put("http://example.com/a", "A".getBytes(StandardCharsets.UTF_8));
        lru.put("http://example.com/b", "B".getBytes(StandardCharsets.UTF_8));

        // Access 'a' so 'b' becomes the least recently used entry
        verify(lru.get("http://example.com/a") != null, "Entry 'a' must hit");
        lru.put("http://example.com/c", "C".getBytes(StandardCharsets.UTF_8));

        verify(lru.get("http://example.com/a") != null, "Recently accessed 'a' should stay");
        verify(lru.get("http://example.com/b") == null, "Least recently used 'b' must be evicted");
        verify(lru.get("http://example.com/c") != null, "Newly inserted 'c' should stay");
        verify(lru.size() == 2, "Cache size must remain bounded at 2");
        pass("testLruEvictionOrder");
    }

    private static void testMemoryBoundedEvictionAndReplacement() {
        HttpCache cache = new HttpCache(100, 60_000, 12);
        cache.put("http://example.com/1", new byte[6]);
        cache.put("http://example.com/2", new byte[6]);
        verify(cache.getCurrentMemoryBytes() == 12, "Expected 12 bytes used");

        // Replace key '1' with smaller payload (4 bytes) -> total 10 bytes
        cache.put("http://example.com/1", new byte[4]);
        verify(cache.getCurrentMemoryBytes() == 10, "Expected 10 bytes after replacement");

        // Insert 5 bytes -> total 15 > 12 -> evicts LRU ('2', 6 bytes), leaving 9 bytes
        cache.put("http://example.com/3", new byte[5]);
        verify(cache.get("http://example.com/2") == null, "LRU entry '2' must be evicted on memory overflow");
        verify(cache.get("http://example.com/1") != null, "Replaced entry '1' should still exist");
        verify(cache.get("http://example.com/3") != null, "New entry '3' should exist");
        verify(cache.getCurrentMemoryBytes() == 9, "Expected 9 bytes after eviction");

        // Single entry exceeding maxMemoryBytes must be ignored
        cache.put("http://example.com/oversized", new byte[13]);
        verify(cache.get("http://example.com/oversized") == null, "Oversized entry must not be stored");
        verify(cache.getCurrentMemoryBytes() == 9, "Memory usage must remain unchanged");
        pass("testMemoryBoundedEvictionAndReplacement");
    }

    private static void testNullAndClearHandling() {
        HttpCache cache = new HttpCache(5, 60_000);
        cache.put(null, new byte[4]);
        cache.put("http://example.com/null-val", null);
        verify(cache.get(null) == null, "Null key get must return null");
        verify(cache.size() == 0, "Null keys/values must not be stored");

        cache.put("http://example.com/k", new byte[8]);
        verify(cache.size() == 1 && cache.getCurrentMemoryBytes() == 8, "Entry should be stored");
        cache.clear();
        verify(cache.size() == 0 && cache.getCurrentMemoryBytes() == 0, "clear() must reset size and memory bytes");
        verify(cache.getCacheHits() == 0 && cache.getCacheMisses() == 1, "Hit/miss counters should track accurately");
        pass("testNullAndClearHandling");
    }

    private static void testConcurrentThreadSafety() throws Exception {
        HttpCache cache = new HttpCache(32, 60_000, 1024 * 1024);
        for (int i = 0; i < 32; i++) {
            cache.put("http://example.com/key-" + i, ("payload-" + i).getBytes(StandardCharsets.UTF_8));
        }

        int threads = 16;
        int iterations = 2000;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        List<Future<?>> futures = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            final int threadId = t;
            futures.add(pool.submit(() -> {
                for (int i = 0; i < iterations; i++) {
                    String key = "http://example.com/key-" + ((threadId + i) % 48);
                    if (i % 8 == 0) {
                        cache.put(key, ("payload-" + i).getBytes(StandardCharsets.UTF_8));
                    } else {
                        cache.get(key);
                    }
                }
            }));
        }
        for (Future<?> future : futures) {
            future.get(15, TimeUnit.SECONDS);
        }
        pool.shutdownNow();

        verify(cache.size() <= 32, "Cache exceeded maxCapacity under concurrency: " + cache.size());
        verify(cache.getCurrentMemoryBytes() <= 1024 * 1024, "Cache exceeded memory bound under concurrency");
        verify(cache.getHitRatio() > 0.0, "Expected positive hit ratio under concurrent workload");
        pass("testConcurrentThreadSafety");
    }
}
