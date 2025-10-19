package com.stoa.md.queue;

import com.stoa.md.model.RawEvent;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Bounded queue for a single venue with metrics and backpressure handling.
 * Wraps ArrayBlockingQueue with additional monitoring and statistics.
 */
public class VenueQueue {

    private static final Logger logger = LoggerFactory.getLogger(VenueQueue.class);

    private final String venue;
    private final BlockingQueue<RawEvent> queue;
    private final MeterRegistry meterRegistry;

    // Statistics
    private final AtomicLong totalOffered = new AtomicLong(0);
    private final AtomicLong totalDropped = new AtomicLong(0);
    private final AtomicLong totalDrained = new AtomicLong(0);

    // Metrics
    private final Gauge queueDepth;
    private final Gauge queueUtilization;

    public VenueQueue(String venue, int capacity, MeterRegistry meterRegistry) {
        this.venue = venue;
        this.queue = new ArrayBlockingQueue<>(capacity);
        this.meterRegistry = meterRegistry;

        // Register metrics
        this.queueDepth = Gauge.builder("fanin_queue_depth", this, VenueQueue::getCurrentDepth)
                .tag("venue", venue)
                .register(meterRegistry);

        this.queueUtilization = Gauge.builder("fanin_queue_utilization", this, VenueQueue::getUtilization)
                .tag("venue", venue)
                .register(meterRegistry);
    }

    /**
     * Offer an event to the queue with timeout
     * 
     * @param event   The event to offer
     * @param timeout Timeout in milliseconds
     * @return true if offered successfully, false if dropped
     */
    public boolean offer(RawEvent event, long timeout, TimeUnit unit) {
        totalOffered.incrementAndGet();

        try {
            boolean offered = queue.offer(event, timeout, unit);
            if (!offered) {
                totalDropped.incrementAndGet();
                logger.debug("Queue full, dropped event from venue: {}", venue);
            }
            return offered;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            totalDropped.incrementAndGet();
            return false;
        }
    }

    /**
     * Offer an event to the queue without blocking
     * 
     * @param event The event to offer
     * @return true if offered successfully, false if dropped
     */
    public boolean offer(RawEvent event) {
        totalOffered.incrementAndGet();

        boolean offered = queue.offer(event);
        if (!offered) {
            totalDropped.incrementAndGet();
            logger.debug("Queue full, dropped event from venue: {}", venue);
        }
        return offered;
    }

    /**
     * Drain events from the queue into a collection
     * 
     * @param collection The collection to drain into
     * @return Number of events drained
     */
    public int drainTo(java.util.Collection<? super RawEvent> collection) {
        int drained = queue.drainTo(collection);
        totalDrained.addAndGet(drained);
        return drained;
    }

    /**
     * Drain up to maxElements events from the queue
     * 
     * @param collection  The collection to drain into
     * @param maxElements Maximum number of elements to drain
     * @return Number of events drained
     */
    public int drainTo(java.util.Collection<? super RawEvent> collection, int maxElements) {
        int drained = queue.drainTo(collection, maxElements);
        totalDrained.addAndGet(drained);
        return drained;
    }

    /**
     * Get the current queue depth
     */
    public int getCurrentDepth() {
        return queue.size();
    }

    /**
     * Get the queue capacity
     */
    public int getCapacity() {
        return queue.remainingCapacity() + queue.size();
    }

    /**
     * Get the queue utilization (0.0 to 1.0)
     */
    public double getUtilization() {
        int capacity = getCapacity();
        return capacity > 0 ? (double) getCurrentDepth() / capacity : 0.0;
    }

    /**
     * Check if the queue is empty
     */
    public boolean isEmpty() {
        return queue.isEmpty();
    }

    /**
     * Check if the queue is full
     */
    public boolean isFull() {
        return queue.remainingCapacity() == 0;
    }

    /**
     * Get queue statistics
     */
    public QueueStats getStats() {
        return new QueueStats(
                venue,
                getCurrentDepth(),
                getCapacity(),
                getUtilization(),
                totalOffered.get(),
                totalDropped.get(),
                totalDrained.get());
    }

    /**
     * Get the underlying queue (for advanced operations)
     */
    public BlockingQueue<RawEvent> getQueue() {
        return queue;
    }

}
