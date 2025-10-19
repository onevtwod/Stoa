package com.stoa.md.normalize;

import com.stoa.md.model.MdEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Lightweight deduplicator for market data events using LFU cache.
 * Maintains a small cache of recent event signatures to detect duplicates.
 */
public class EventDeduplicator {

    private static final Logger logger = LoggerFactory.getLogger(EventDeduplicator.class);

    private final int maxCacheSize;
    private final ConcurrentHashMap<String, EventSignature> cache;
    private final AtomicLong totalChecked = new AtomicLong(0);
    private final AtomicLong totalDuplicates = new AtomicLong(0);

    public EventDeduplicator(int maxCacheSize) {
        this.maxCacheSize = maxCacheSize;
        this.cache = new ConcurrentHashMap<>(maxCacheSize * 2); // Load factor 0.5
    }

    /**
     * Check if an event is a duplicate
     * 
     * @param event The event to check
     * @return true if the event is a duplicate
     */
    public boolean isDuplicate(MdEvent event) {
        totalChecked.incrementAndGet();

        String signature = createSignature(event);
        EventSignature existing = cache.get(signature);

        if (existing != null) {
            existing.incrementCount();
            totalDuplicates.incrementAndGet();
            return true;
        }

        // Add new signature
        cache.put(signature, new EventSignature(System.currentTimeMillis()));

        // Cleanup if cache is too large
        if (cache.size() > maxCacheSize) {
            cleanupCache();
        }

        return false;
    }

    /**
     * Create a signature for an event based on key fields
     */
    private String createSignature(MdEvent event) {
        StringBuilder sb = new StringBuilder();
        sb.append(event.venue()).append("|");
        sb.append(event.symbol()).append("|");
        sb.append(event.type()).append("|");

        if (event.hasExchangeTimestamp()) {
            sb.append(event.exchTsMicros()).append("|");
        }

        if (event.isPriceUpdate()) {
            sb.append(String.format("%.8f", event.price())).append("|");
            sb.append(String.format("%.8f", event.quantity()));
        }

        if (event.hasSequence()) {
            sb.append("|").append(event.sequence());
        }

        return sb.toString();
    }

    /**
     * Clean up the cache by removing least frequently used entries
     */
    private void cleanupCache() {
        if (cache.size() <= maxCacheSize) {
            return;
        }

        int toRemove = cache.size() - maxCacheSize;
        logger.debug("Cleaning up {} entries from deduplicator cache", toRemove);

        // Simple cleanup: remove oldest entries
        long cutoffTime = System.currentTimeMillis() - 60000; // 1 minute ago

        cache.entrySet().removeIf(entry -> {
            EventSignature signature = entry.getValue();
            return signature.getLastSeen() < cutoffTime;
        });

        // If still too large, remove least frequently used
        if (cache.size() > maxCacheSize) {
            cache.entrySet().stream()
                    .sorted((e1, e2) -> Integer.compare(e1.getValue().getCount(), e2.getValue().getCount()))
                    .limit(toRemove)
                    .forEach(entry -> cache.remove(entry.getKey()));
        }
    }

    /**
     * Get deduplicator statistics
     */
    public DeduplicatorStats getStats() {
        return new DeduplicatorStats(
                cache.size(),
                maxCacheSize,
                totalChecked.get(),
                totalDuplicates.get());
    }

    /**
     * Clear the cache (for shutdown)
     */
    public void clear() {
        cache.clear();
        logger.info("Cleared deduplicator cache");
    }

    /**
     * Event signature for caching
     */
    private static class EventSignature {
        private final long firstSeen;
        private long lastSeen;
        private int count;

        public EventSignature(long timestamp) {
            this.firstSeen = timestamp;
            this.lastSeen = timestamp;
            this.count = 1;
        }

        public void incrementCount() {
            this.count++;
            this.lastSeen = System.currentTimeMillis();
        }

        public long getFirstSeen() {
            return firstSeen;
        }

        public long getLastSeen() {
            return lastSeen;
        }

        public int getCount() {
            return count;
        }
    }

    /**
     * Deduplicator statistics record
     */
    public record DeduplicatorStats(
            int cacheSize,
            int maxCacheSize,
            long totalChecked,
            long totalDuplicates) {

        /**
         * Get cache utilization (0.0 to 1.0)
         */
        public double getCacheUtilization() {
            return maxCacheSize > 0 ? (double) cacheSize / maxCacheSize : 0.0;
        }

        /**
         * Get duplicate rate (0.0 to 1.0)
         */
        public double getDuplicateRate() {
            return totalChecked > 0 ? (double) totalDuplicates / totalChecked : 0.0;
        }
    }
}
