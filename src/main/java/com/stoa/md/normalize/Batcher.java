package com.stoa.md.normalize;

import com.stoa.md.model.MdEvent;
import com.stoa.md.model.RawEvent;
import com.stoa.md.queue.DrainPolicy;
import com.stoa.md.queue.QueueMonitor;
import com.stoa.md.queue.VenueQueue;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Main batcher component that drains venue queues, normalizes events,
 * and manages reordering and deduplication.
 */
public class Batcher {

    private static final Logger logger = LoggerFactory.getLogger(Batcher.class);

    private final Map<String, VenueQueue> venueQueues;
    private final Normalizer normalizer;
    private final ReorderBuffer reorderBuffer;
    private final EventDeduplicator deduplicator;
    private final DrainPolicy drainPolicy;
    private final QueueMonitor queueMonitor;
    private final MeterRegistry meterRegistry;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong totalProcessed = new AtomicLong(0);
    private final AtomicLong totalDropped = new AtomicLong(0);

    // Metrics
    private final Counter eventsProcessed;
    private final Counter eventsDropped;
    private final Timer batchProcessingTime;
    private final Timer.Sample batchSample;

    public Batcher(Map<String, VenueQueue> venueQueues, Normalizer normalizer,
            ReorderBuffer reorderBuffer, EventDeduplicator deduplicator,
            DrainPolicy drainPolicy, QueueMonitor queueMonitor,
            MeterRegistry meterRegistry) {
        this.venueQueues = venueQueues;
        this.normalizer = normalizer;
        this.reorderBuffer = reorderBuffer;
        this.deduplicator = deduplicator;
        this.drainPolicy = drainPolicy;
        this.queueMonitor = queueMonitor;
        this.meterRegistry = meterRegistry;

        // Initialize metrics
        this.eventsProcessed = Counter.builder("fanin_events_processed_total")
                .register(meterRegistry);

        this.eventsDropped = Counter.builder("fanin_events_dropped_total")
                .register(meterRegistry);

        this.batchProcessingTime = Timer.builder("fanin_batch_processing_time_ms")
                .register(meterRegistry);

        this.batchSample = Timer.start(meterRegistry);
    }

    /**
     * Start the batcher
     */
    public void start() {
        if (running.compareAndSet(false, true)) {
            logger.info("Starting batcher with {} venues", venueQueues.size());
            // The batcher runs in the main processing loop
        }
    }

    /**
     * Stop the batcher
     */
    public void stop() {
        if (running.compareAndSet(true, false)) {
            logger.info("Stopping batcher");
            batchSample.stop(batchProcessingTime);
        }
    }

    /**
     * Process a single batch of events
     * 
     * @return List of normalized and ordered events ready for publishing
     */
    public List<MdEvent> processBatch() {
        if (!running.get()) {
            return List.of();
        }

        Timer.Sample sample = Timer.start(meterRegistry);
        List<MdEvent> result = new ArrayList<>();

        try {
            // Drain events from all venue queues
            List<RawEvent> rawEvents = drainAllQueues();

            if (rawEvents.isEmpty()) {
                return List.of();
            }

            // Normalize events
            List<MdEvent> normalizedEvents = new ArrayList<>();
            for (RawEvent rawEvent : rawEvents) {
                List<MdEvent> events = normalizer.normalize(rawEvent);
                normalizedEvents.addAll(events);
            }

            // Deduplicate and add to reorder buffer
            for (MdEvent event : normalizedEvents) {
                if (!deduplicator.isDuplicate(event)) {
                    List<MdEvent> flushed = reorderBuffer.addEvent(event);
                    result.addAll(flushed);
                }
            }

            // Check if reorder buffer can flush more events
            List<MdEvent> additionalFlushed = reorderBuffer.checkAndFlush();
            result.addAll(additionalFlushed);

            // Update statistics
            totalProcessed.addAndGet(normalizedEvents.size());
            eventsProcessed.increment(normalizedEvents.size());

            if (!result.isEmpty()) {
                logger.debug("Processed batch: {} raw events -> {} normalized events -> {} final events",
                        rawEvents.size(), normalizedEvents.size(), result.size());
            }

            return result;

        } catch (Exception e) {
            logger.error("Error processing batch: {}", e.getMessage(), e);
            totalDropped.incrementAndGet();
            eventsDropped.increment();
            return List.of();
        } finally {
            sample.stop(batchProcessingTime);
        }
    }

    /**
     * Drain events from all venue queues using the drain policy
     */
    private List<RawEvent> drainAllQueues() {
        List<RawEvent> allEvents = new ArrayList<>();

        for (Map.Entry<String, VenueQueue> entry : venueQueues.entrySet()) {
            String venue = entry.getKey();
            VenueQueue queue = entry.getValue();

            if (queue.isEmpty()) {
                continue;
            }

            // Calculate batch size based on drain policy
            int batchSize = drainPolicy.calculateBatchSize(
                    queue.getStats(), 0, 0); // TODO: Track last batch size and processing time

            if (batchSize > 0) {
                List<RawEvent> venueEvents = new ArrayList<>();
                int drained = queue.drainTo(venueEvents, batchSize);

                if (drained > 0) {
                    allEvents.addAll(venueEvents);
                    logger.debug("Drained {} events from venue {}", drained, venue);
                }
            }
        }

        return allEvents;
    }

    /**
     * Force flush the reorder buffer (for shutdown)
     */
    public List<MdEvent> forceFlush() {
        logger.info("Force flushing reorder buffer");
        return reorderBuffer.forceFlush();
    }

    /**
     * Get batcher statistics
     */
    public BatcherStats getStats() {
        return new BatcherStats(
                totalProcessed.get(),
                totalDropped.get(),
                reorderBuffer.getStats(),
                deduplicator.getStats());
    }

    /**
     * Check if the batcher is running
     */
    public boolean isRunning() {
        return running.get();
    }

    /**
     * Batcher statistics record
     */
    public record BatcherStats(
            long totalProcessed,
            long totalDropped,
            ReorderBuffer.BufferStats reorderStats,
            EventDeduplicator.DeduplicatorStats deduplicatorStats) {

        /**
         * Get the drop rate (0.0 to 1.0)
         */
        public double getDropRate() {
            long total = totalProcessed + totalDropped;
            return total > 0 ? (double) totalDropped / total : 0.0;
        }

        /**
         * Get the processing rate (events per second)
         */
        public double getProcessingRate() {
            return totalProcessed; // This would need time tracking for actual rate
        }
    }
}
