package com.corecache.proxy.cache;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class HttpCache {

    public static final long DEFAULT_MAX_MEMORY_BYTES = 50L * 1024 * 1024; // 50 MB

    public static class CacheEntry {
        private final byte[] payloadData;
        private final long creationTimestampMs;
        private final long ttlDurationMs;
        private long hitCount;

        public CacheEntry(byte[] payloadData, long ttlDurationMs) {
            this.payloadData = payloadData;
            this.creationTimestampMs = System.currentTimeMillis();
            this.ttlDurationMs = ttlDurationMs;
            this.hitCount = 0;
        }

        public byte[] getCachedPayloadData() {
            return payloadData;
        }

        public int getPayloadSize() {
            return payloadData.length;
        }

        public long getHitCount() {
            return hitCount;
        }

        private void incrementHitCount() {
            hitCount++;
        }

        public boolean isExpired() {
            return ttlDurationMs <= 0 || (System.currentTimeMillis() - creationTimestampMs) >= ttlDurationMs;
        }
    }

    private final int maxCapacity;
    private final long defaultTtlMs;
    private final long maxMemoryBytes;
    private final Map<String, CacheEntry> cacheStorageMap;
    private long currentMemoryBytes = 0;
    
    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
    private final ReentrantReadWriteLock.ReadLock readLock = rwLock.readLock();
    private final ReentrantReadWriteLock.WriteLock writeLock = rwLock.writeLock();

    private final AtomicLong hitCounter = new AtomicLong(0);
    private final AtomicLong missCounter = new AtomicLong(0);

    public HttpCache(int maxCapacity, long defaultTtlMs, long maxMemoryBytes) {
        if (maxCapacity < 0) {
            throw new IllegalArgumentException("maxCapacity must be non-negative");
        }
        if (defaultTtlMs < 0) {
            throw new IllegalArgumentException("defaultTtlMs must be non-negative");
        }
        if (maxMemoryBytes < 0) {
            throw new IllegalArgumentException("maxMemoryBytes must be non-negative");
        }
        this.maxCapacity = maxCapacity;
        this.defaultTtlMs = defaultTtlMs;
        this.maxMemoryBytes = maxMemoryBytes;
        // accessOrder = true enables LRU eviction order
        this.cacheStorageMap = new LinkedHashMap<>(Math.max(1, maxCapacity), 0.75f, true);
    }

    public HttpCache(int maxCapacity, long defaultTtlMs) {
        this(maxCapacity, defaultTtlMs, DEFAULT_MAX_MEMORY_BYTES);
    }

    public HttpCache() {
        this(100, 60_000, DEFAULT_MAX_MEMORY_BYTES);
    }

    public byte[] get(String targetUrl) {
        if (targetUrl == null) {
            missCounter.incrementAndGet();
            return null;
        }

        // Write lock is required because access-ordered LinkedHashMap.get() mutates internal links
        writeLock.lock();
        try {
            CacheEntry entry = cacheStorageMap.get(targetUrl);
            if (entry == null) {
                missCounter.incrementAndGet();
                return null;
            }

            if (entry.isExpired()) {
                currentMemoryBytes -= entry.getPayloadSize();
                cacheStorageMap.remove(targetUrl);
                missCounter.incrementAndGet();
                return null;
            }

            entry.incrementHitCount();
            hitCounter.incrementAndGet();
            return entry.getCachedPayloadData();
        } finally {
            writeLock.unlock();
        }
    }

    public void put(String targetUrl, byte[] payloadData) {
        put(targetUrl, payloadData, defaultTtlMs);
    }

    public void put(String targetUrl, byte[] payloadData, long ttlDurationMs) {
        if (targetUrl == null || payloadData == null || maxCapacity == 0 || ttlDurationMs <= 0) {
            return;
        }
        if (payloadData.length > maxMemoryBytes) {
            return;
        }

        writeLock.lock();
        try {
            CacheEntry previous = cacheStorageMap.put(targetUrl, new CacheEntry(payloadData, ttlDurationMs));
            if (previous != null) {
                currentMemoryBytes -= previous.getPayloadSize();
            }
            currentMemoryBytes += payloadData.length;

            while (cacheStorageMap.size() > maxCapacity || currentMemoryBytes > maxMemoryBytes) {
                String oldestEntryKey = cacheStorageMap.keySet().iterator().next();
                CacheEntry evicted = cacheStorageMap.remove(oldestEntryKey);
                if (evicted != null) {
                    currentMemoryBytes -= evicted.getPayloadSize();
                }
            }
        } finally {
            writeLock.unlock();
        }
    }

    public int size() {
        readLock.lock();
        try {
            return cacheStorageMap.size();
        } finally {
            readLock.unlock();
        }
    }

    public void clear() {
        writeLock.lock();
        try {
            cacheStorageMap.clear();
            currentMemoryBytes = 0;
        } finally {
            writeLock.unlock();
        }
    }

    public long getCurrentMemoryBytes() {
        readLock.lock();
        try {
            return currentMemoryBytes;
        } finally {
            readLock.unlock();
        }
    }

    public long getMaxMemoryBytes() {
        return maxMemoryBytes;
    }

    public int getMaxCapacity() {
        return maxCapacity;
    }

    public long getCacheHits() {
        return hitCounter.get();
    }

    public long getCacheMisses() {
        return missCounter.get();
    }

    public double getHitRatio() {
        long hits = hitCounter.get();
        long total = hits + missCounter.get();
        return total == 0 ? 0.0 : (hits * 100.0) / total;
    }
}

