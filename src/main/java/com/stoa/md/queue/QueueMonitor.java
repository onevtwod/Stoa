package com.stoa.md.queue;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Monitors venue queues and manages backpressure modes.
 * Switches between NORMAL and CONGESTED modes based on queue conditions.
 */
public class QueueMonitor {

    private static final Logger logger = LoggerFactory.getLogger(QueueMonitor.class);

    public enum BackpressureMode {
        NORMAL, // Normal processing with full parsing
        CONGESTED // Congested mode with reduced parsing and prioritization
    }

    private final Map<String, VenueQueue> venueQueues;
    private final MeterRegistry meterRegistry;
    private final ScheduledExecutorService scheduler;
    private final AtomicBoolean running = new AtomicBoolean(false);

    // Configuration
    private final double congestionThreshold;
    private final double recoveryThreshold;
    private final long checkIntervalMs;
    private final long sustainedCongestionMs;

    // State tracking
    private final Map<String, BackpressureMode> venueModes = new ConcurrentHashMap<>();
    private final Map<String, Long> congestionStartTimes = new ConcurrentHashMap<>();

    // Metrics
    private final Counter modeSwitches;
    private final Counter congestionEvents;

    public QueueMonitor(Map<String, VenueQueue> venueQueues, MeterRegistry meterRegistry,
            double congestionThreshold, double recoveryThreshold,
            long checkIntervalMs, long sustainedCongestionMs) {
        this.venueQueues = venueQueues;
        this.meterRegistry = meterRegistry;
        this.congestionThreshold = congestionThreshold;
        this.recoveryThreshold = recoveryThreshold;
        this.checkIntervalMs = checkIntervalMs;
        this.sustainedCongestionMs = sustainedCongestionMs;

        this.scheduler = Executors.newScheduledThreadPool(1, r -> {
            Thread t = new Thread(r, "queue-monitor");
            t.setDaemon(true);
            return t;
        });

        // Initialize metrics
        this.modeSwitches = Counter.builder("fanin_mode_switches_total")
                .register(meterRegistry);

        this.congestionEvents = Counter.builder("fanin_congestion_events_total")
                .register(meterRegistry);

        // Initialize all venues in NORMAL mode
        venueQueues.keySet().forEach(venue -> venueModes.put(venue, BackpressureMode.NORMAL));
    }

    /**
     * Start monitoring
     */
    public void start() {
        if (running.compareAndSet(false, true)) {
            logger.info("Starting queue monitor with congestion threshold: {}", congestionThreshold);
            scheduler.scheduleWithFixedDelay(this::checkQueues, 0, checkIntervalMs, TimeUnit.MILLISECONDS);
        }
    }

    /**
     * Stop monitoring
     */
    public void stop() {
        if (running.compareAndSet(true, false)) {
            logger.info("Stopping queue monitor");
            scheduler.shutdown();
            try {
                if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                    scheduler.shutdownNow();
                }
            } catch (InterruptedException e) {
                scheduler.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }

    private void checkQueues() {
        long now = System.currentTimeMillis();

        for (Map.Entry<String, VenueQueue> entry : venueQueues.entrySet()) {
            String venue = entry.getKey();
            VenueQueue queue = entry.getValue();
            QueueStats stats = queue.getStats();

            BackpressureMode currentMode = venueModes.get(venue);
            BackpressureMode newMode = determineMode(stats, currentMode, now);

            if (newMode != currentMode) {
                switchMode(venue, currentMode, newMode, now);
            }
        }
    }

    private BackpressureMode determineMode(QueueStats stats, BackpressureMode currentMode, long now) {
        double utilization = stats.utilization();
        double dropRate = stats.getDropRate();

        // Check for congestion
        if (utilization > congestionThreshold || dropRate > 0.01) {
            if (currentMode == BackpressureMode.NORMAL) {
                // Start tracking congestion time
                congestionStartTimes.put(stats.venue(), now);
            }

            // Check if congestion has been sustained
            Long congestionStart = congestionStartTimes.get(stats.venue());
            if (congestionStart != null && (now - congestionStart) > sustainedCongestionMs) {
                return BackpressureMode.CONGESTED;
            }
        }

        // Check for recovery
        if (currentMode == BackpressureMode.CONGESTED) {
            if (utilization < recoveryThreshold && dropRate < 0.001) {
                congestionStartTimes.remove(stats.venue());
                return BackpressureMode.NORMAL;
            }
        }

        return currentMode;
    }

    private void switchMode(String venue, BackpressureMode from, BackpressureMode to, long now) {
        logger.info("Switching venue {} from {} to {} mode", venue, from, to);

        venueModes.put(venue, to);
        modeSwitches.increment();

        if (to == BackpressureMode.CONGESTED) {
            congestionEvents.increment();
            logger.warn("Venue {} entered CONGESTED mode - queue utilization: {}, drop rate: {}",
                    venue, venueQueues.get(venue).getStats().utilization(),
                    venueQueues.get(venue).getStats().getDropRate());
        } else {
            logger.info("Venue {} recovered to NORMAL mode", venue);
        }
    }

    /**
     * Get the current backpressure mode for a venue
     */
    public BackpressureMode getMode(String venue) {
        return venueModes.getOrDefault(venue, BackpressureMode.NORMAL);
    }

    /**
     * Check if a venue is in congested mode
     */
    public boolean isCongested(String venue) {
        return getMode(venue) == BackpressureMode.CONGESTED;
    }

    /**
     * Get monitoring statistics
     */
    public MonitoringStats getStats() {
        Map<String, BackpressureMode> modes = Map.copyOf(venueModes);
        Map<String, QueueStats> queueStats = new ConcurrentHashMap<>();

        venueQueues.forEach((venue, queue) -> queueStats.put(venue, queue.getStats()));

        return new MonitoringStats(modes, queueStats);
    }

    /**
     * Monitoring statistics record
     */
    public record MonitoringStats(
            Map<String, BackpressureMode> venueModes,
            Map<String, QueueStats> queueStats) {

        /**
         * Get the number of venues in congested mode
         */
        public long getCongestedVenueCount() {
            return venueModes.values().stream()
                    .mapToLong(mode -> mode == BackpressureMode.CONGESTED ? 1 : 0)
                    .sum();
        }

        /**
         * Get the total queue utilization across all venues
         */
        public double getTotalUtilization() {
            return queueStats.values().stream()
                    .mapToDouble(QueueStats::utilization)
                    .average()
                    .orElse(0.0);
        }

        /**
         * Get the total drop rate across all venues
         */
        public double getTotalDropRate() {
            return queueStats.values().stream()
                    .mapToDouble(QueueStats::getDropRate)
                    .average()
                    .orElse(0.0);
        }
    }
}
