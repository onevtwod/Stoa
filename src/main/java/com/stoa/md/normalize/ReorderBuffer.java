package com.stoa.md.normalize;

import com.stoa.md.model.MdEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Time-window reorder buffer for market data events.
 * Sorts events by timestamp within a configurable time window to handle
 * out-of-order delivery.
 */
public class ReorderBuffer {

    private static final Logger logger = LoggerFactory.getLogger(ReorderBuffer.class);

    private final long windowSizeNanos;
    private final int maxBufferSize;
    private final List<MdEvent> buffer;
    private final AtomicLong totalBuffered = new AtomicLong(0);
    private final AtomicLong totalFlushed = new AtomicLong(0);
    private final AtomicLong totalDropped = new AtomicLong(0);

    // Comparator for sorting events by timestamp
    private static final Comparator<MdEvent> TIMESTAMP_COMPARATOR = (e1, e2) -> {
        // Primary sort by exchange timestamp (if available), secondary by receive
        // timestamp
        long ts1 = e1.hasExchangeTimestamp() ? e1.exchTsMicros() : e1.recvTsNanos() / 1000;
        long ts2 = e2.hasExchangeTimestamp() ? e2.exchTsMicros() : e2.recvTsNanos() / 1000;

        int result = Long.compare(ts1, ts2);
        if (result == 0) {
            // If timestamps are equal, use receive timestamp for tie-breaking
            return Long.compare(e1.recvTsNanos(), e2.recvTsNanos());
        }
        return result;
    };

    public ReorderBuffer(long windowSizeNanos, int maxBufferSize) {
        this.windowSizeNanos = windowSizeNanos;
        this.maxBufferSize = maxBufferSize;
        this.buffer = new ArrayList<>(maxBufferSize);
    }

    /**
     * Add an event to the reorder buffer
     * 
     * @param event The event to add
     * @return List of events that can be flushed (may be empty)
     */
    public synchronized List<MdEvent> addEvent(MdEvent event) {
        buffer.add(event);
        totalBuffered.incrementAndGet();

        // Check if buffer is full
        if (buffer.size() >= maxBufferSize) {
            logger.warn("Reorder buffer full, forcing flush of {} events", buffer.size());
            return forceFlush();
        }

        // Check if we can flush any events
        return checkAndFlush();
    }

    /**
     * Check if any events can be flushed based on time window
     * 
     * @return List of events that can be flushed
     */
    public synchronized List<MdEvent> checkAndFlush() {
        if (buffer.isEmpty()) {
            return List.of();
        }

        long now = System.nanoTime();
        List<MdEvent> toFlush = new ArrayList<>();
        List<MdEvent> toKeep = new ArrayList<>();

        for (MdEvent event : buffer) {
            long eventTime = event.hasExchangeTimestamp() ? event.exchTsMicros() * 1000 : event.recvTsNanos();

            if (now - eventTime > windowSizeNanos) {
                toFlush.add(event);
            } else {
                toKeep.add(event);
            }
        }

        if (!toFlush.isEmpty()) {
            // Sort events before flushing
            toFlush.sort(TIMESTAMP_COMPARATOR);
            totalFlushed.addAndGet(toFlush.size());

            // Update buffer
            buffer.clear();
            buffer.addAll(toKeep);
        }

        return toFlush;
    }

    /**
     * Force flush all events in the buffer
     * 
     * @return All events in the buffer, sorted by timestamp
     */
    public synchronized List<MdEvent> forceFlush() {
        if (buffer.isEmpty()) {
            return List.of();
        }

        // Sort all events by timestamp
        buffer.sort(TIMESTAMP_COMPARATOR);
        List<MdEvent> result = new ArrayList<>(buffer);

        totalFlushed.addAndGet(result.size());
        buffer.clear();

        return result;
    }

    /**
     * Get the current buffer size
     */
    public synchronized int getCurrentSize() {
        return buffer.size();
    }

    /**
     * Check if the buffer is empty
     */
    public synchronized boolean isEmpty() {
        return buffer.isEmpty();
    }

    /**
     * Check if the buffer is full
     */
    public synchronized boolean isFull() {
        return buffer.size() >= maxBufferSize;
    }

    /**
     * Get buffer statistics
     */
    public BufferStats getStats() {
        return new BufferStats(
                getCurrentSize(),
                maxBufferSize,
                windowSizeNanos,
                totalBuffered.get(),
                totalFlushed.get(),
                totalDropped.get());
    }

    /**
     * Clear the buffer (for shutdown)
     */
    public synchronized void clear() {
        int dropped = buffer.size();
        totalDropped.addAndGet(dropped);
        buffer.clear();

        if (dropped > 0) {
            logger.warn("Cleared reorder buffer, dropped {} events", dropped);
        }
    }

    /**
     * Buffer statistics record
     */
    public record BufferStats(
            int currentSize,
            int maxSize,
            long windowSizeNanos,
            long totalBuffered,
            long totalFlushed,
            long totalDropped) {

        /**
         * Get buffer utilization (0.0 to 1.0)
         */
        public double getUtilization() {
            return maxSize > 0 ? (double) currentSize / maxSize : 0.0;
        }

        /**
         * Get the drop rate (0.0 to 1.0)
         */
        public double getDropRate() {
            long total = totalBuffered;
            return total > 0 ? (double) totalDropped / total : 0.0;
        }

        /**
         * Get the window size in milliseconds
         */
        public long getWindowSizeMs() {
            return windowSizeNanos / 1_000_000;
        }
    }
}
