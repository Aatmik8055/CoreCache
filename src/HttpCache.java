import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class HttpCache {

    public static class CacheEntry {
        private final byte[] payloadData;
        private final long creationTimestampMs;
        private final long ttlDurationMs;

        public CacheEntry(byte[] payloadData, long ttlDurationMs) {
            this.payloadData = payloadData;
            this.creationTimestampMs = System.currentTimeMillis();
            this.ttlDurationMs = ttlDurationMs;
        }

        public byte[] getCachedPayloadData() {
            return payloadData;
        }

        public boolean isExpired() {
            return System.currentTimeMillis() - creationTimestampMs > ttlDurationMs;
        }
    }

    private final int maxCapacity;
    private final long defaultTtlMs;
    private final Map<String, CacheEntry> cacheStorageMap;
    
    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
    private final ReentrantReadWriteLock.ReadLock readLock = rwLock.readLock();
    private final ReentrantReadWriteLock.WriteLock writeLock = rwLock.writeLock();

    private final AtomicLong hitCounter = new AtomicLong(0);
    private final AtomicLong missCounter = new AtomicLong(0);

    public HttpCache(int maxCapacity, long defaultTtlMs) {
        this.maxCapacity = maxCapacity;
        this.defaultTtlMs = defaultTtlMs;
        // accessOrder = true enables LRU eviction order
        this.cacheStorageMap = new LinkedHashMap<>(maxCapacity, 0.75f, true);
    }

    public HttpCache() {
        this(100, 60_000);
    }

    public byte[] get(String targetUrl) {
        readLock.lock();
        CacheEntry entry;
        try {
            entry = cacheStorageMap.get(targetUrl);
        } finally {
            readLock.unlock();
        }

        if (entry == null) {
            missCounter.incrementAndGet();
            return null;
        }

        if (entry.isExpired()) {
            writeLock.lock();
            try {
                CacheEntry checkExpiredEntry = cacheStorageMap.get(targetUrl);
                if (checkExpiredEntry != null && checkExpiredEntry.isExpired()) {
                    cacheStorageMap.remove(targetUrl);
                }
            } finally {
                writeLock.unlock();
            }
            missCounter.incrementAndGet();
            return null;
        }

        hitCounter.incrementAndGet();
        return entry.getCachedPayloadData();
    }

    public void put(String targetUrl, byte[] payloadData) {
        put(targetUrl, payloadData, defaultTtlMs);
    }

    public void put(String targetUrl, byte[] payloadData, long ttlDurationMs) {
        writeLock.lock();
        try {
            cacheStorageMap.put(targetUrl, new CacheEntry(payloadData, ttlDurationMs));

            if (cacheStorageMap.size() > maxCapacity) {
                String oldestEntryKey = cacheStorageMap.keySet().iterator().next();
                cacheStorageMap.remove(oldestEntryKey);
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
        } finally {
            writeLock.unlock();
        }
    }

    public long getCacheHits() {
        return hitCounter.get();
    }

    public long getCacheMisses() {
        return missCounter.get();
    }
}

