package com.stoa.md.publish;

import com.stoa.md.model.MdEvent;
import com.stoa.md.model.MdType;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Publishes periodic snapshots of market data state.
 * Aggregates recent events and publishes mini-snapshots every 100ms.
 */
public class SnapshotPublisher {

    private static final Logger logger = LoggerFactory.getLogger(SnapshotPublisher.class);

    private final long snapshotIntervalMs;
    private final KafkaPublisher kafkaPublisher;
    private final RedisPublisher redisPublisher;
    private final MeterRegistry meterRegistry;
    private final ScheduledExecutorService scheduler;
    private final AtomicBoolean running = new AtomicBoolean(false);

    // State tracking
    private final Map<String, SymbolSnapshot> symbolSnapshots = new ConcurrentHashMap<>();

    // Metrics
    private final Counter snapshotsPublished;
    private final Timer snapshotProcessingTime;

    public SnapshotPublisher(long snapshotIntervalMs, KafkaPublisher kafkaPublisher,
            RedisPublisher redisPublisher, MeterRegistry meterRegistry) {
        this.snapshotIntervalMs = snapshotIntervalMs;
        this.kafkaPublisher = kafkaPublisher;
        this.redisPublisher = redisPublisher;
        this.meterRegistry = meterRegistry;

        this.scheduler = Executors.newScheduledThreadPool(1, r -> {
            Thread t = new Thread(r, "snapshot-publisher");
            t.setDaemon(true);
            return t;
        });

        // Initialize metrics
        this.snapshotsPublished = Counter.builder("fanin_snapshots_published_total")
                .register(meterRegistry);

        this.snapshotProcessingTime = Timer.builder("fanin_snapshot_processing_time_ms")
                .register(meterRegistry);
    }

    /**
     * Start the snapshot publisher
     */
    public void start() {
        if (running.compareAndSet(false, true)) {
            logger.info("Starting snapshot publisher with interval: {}ms", snapshotIntervalMs);
            scheduler.scheduleWithFixedDelay(this::publishSnapshots, 0, snapshotIntervalMs, TimeUnit.MILLISECONDS);
        }
    }

    /**
     * Stop the snapshot publisher
     */
    public void stop() {
        if (running.compareAndSet(true, false)) {
            logger.info("Stopping snapshot publisher");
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

    /**
     * Update symbol state with a new event
     * 
     * @param event The market data event
     */
    public void updateSymbolState(MdEvent event) {
        if (!event.isPriceUpdate()) {
            return; // Only track price updates
        }

        String key = event.venue() + "|" + event.symbol();
        symbolSnapshots.compute(key, (k, snapshot) -> {
            if (snapshot == null) {
                snapshot = new SymbolSnapshot(event.venue(), event.symbol());
            }
            snapshot.update(event);
            return snapshot;
        });
    }

    /**
     * Publish snapshots for all symbols
     */
    private void publishSnapshots() {
        if (!running.get()) {
            return;
        }

        Timer.Sample sample = Timer.start(meterRegistry);

        try {
            List<MdEvent> snapshots = new ArrayList<>();

            for (SymbolSnapshot snapshot : symbolSnapshots.values()) {
                MdEvent snapshotEvent = snapshot.createSnapshot();
                if (snapshotEvent != null) {
                    snapshots.add(snapshotEvent);
                }
            }

            if (!snapshots.isEmpty()) {
                // Publish to Kafka
                kafkaPublisher.publishBatch(snapshots);

                // Publish to Redis
                redisPublisher.publishBatch(snapshots);

                snapshotsPublished.increment(snapshots.size());
                logger.debug("Published {} snapshots", snapshots.size());
            }

        } catch (Exception e) {
            logger.error("Error publishing snapshots: {}", e.getMessage(), e);
        } finally {
            sample.stop(snapshotProcessingTime);
        }
    }

    /**
     * Get snapshot statistics
     */
    public SnapshotStats getStats() {
        return new SnapshotStats(
                symbolSnapshots.size(),
                snapshotsPublished.count(),
                running.get());
    }

    /**
     * Check if the publisher is running
     */
    public boolean isRunning() {
        return running.get();
    }

    /**
     * Symbol snapshot state
     */
    private static class SymbolSnapshot {
        private final String venue;
        private final String symbol;
        private double lastTradePrice = 0.0;
        private double lastTradeQuantity = 0.0;
        private double bestBidPrice = 0.0;
        private double bestBidQuantity = 0.0;
        private double bestAskPrice = 0.0;
        private double bestAskQuantity = 0.0;
        private long lastUpdateTime = 0;
        private int tradeCount = 0;
        private int quoteCount = 0;

        public SymbolSnapshot(String venue, String symbol) {
            this.venue = venue;
            this.symbol = symbol;
        }

        public void update(MdEvent event) {
            this.lastUpdateTime = event.recvTsNanos();

            switch (event.type()) {
                case TRADE:
                    this.lastTradePrice = event.price();
                    this.lastTradeQuantity = event.quantity();
                    this.tradeCount++;
                    break;
                case BID:
                    if (event.price() > this.bestBidPrice) {
                        this.bestBidPrice = event.price();
                        this.bestBidQuantity = event.quantity();
                    }
                    this.quoteCount++;
                    break;
                case ASK:
                    if (this.bestAskPrice == 0.0 || event.price() < this.bestAskPrice) {
                        this.bestAskPrice = event.price();
                        this.bestAskQuantity = event.quantity();
                    }
                    this.quoteCount++;
                    break;
            }
        }

        public MdEvent createSnapshot() {
            if (lastUpdateTime == 0) {
                return null; // No data yet
            }

            // Create a snapshot event with aggregated data
            // For simplicity, we'll create a special snapshot type
            // In a real implementation, you might want a separate SnapshotEvent type

            return new MdEvent(
                    lastUpdateTime,
                    0, // No exchange timestamp for snapshots
                    venue,
                    symbol,
                    MdType.SNAPSHOT,
                    lastTradePrice,
                    lastTradeQuantity,
                    createSnapshotBody(),
                    0);
        }

        private byte[] createSnapshotBody() {
            // Create a simple JSON-like body with snapshot data
            String body = String.format(
                    "{\"bid\":{\"price\":%.8f,\"quantity\":%.8f},\"ask\":{\"price\":%.8f,\"quantity\":%.8f},\"trades\":%d,\"quotes\":%d}",
                    bestBidPrice, bestBidQuantity, bestAskPrice, bestAskQuantity, tradeCount, quoteCount);
            return body.getBytes();
        }
    }

    /**
     * Snapshot statistics record
     */
    public record SnapshotStats(
            int trackedSymbols,
            double totalSnapshots,
            boolean running) {
    }
}
