package com.stoa.md.app;

import com.stoa.md.config.AppConfig;
import com.stoa.md.config.ConfigLoader;
import com.stoa.md.ingress.VenueClient;
import com.stoa.md.ingress.parser.BinanceParser;
import com.stoa.md.ingress.parser.CoinbaseParser;
import com.stoa.md.ingress.parser.OkxParser;
import com.stoa.md.metrics.MetricsRegistry;
import com.stoa.md.model.MdEvent;
import com.stoa.md.normalize.Batcher;
import com.stoa.md.normalize.EventDeduplicator;
import com.stoa.md.normalize.Normalizer;
import com.stoa.md.normalize.ReorderBuffer;
import com.stoa.md.publish.KafkaPublisher;
import com.stoa.md.publish.RedisPublisher;
import com.stoa.md.publish.SnapshotPublisher;
import com.stoa.md.queue.DrainPolicy;
import com.stoa.md.queue.QueueMonitor;
import com.stoa.md.queue.VenueQueue;
import com.stoa.md.queue.QueueStats;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Main application class for the Market Data Fan-In service.
 * Orchestrates all components and manages the processing pipeline.
 */
public class Main {

    private static final Logger logger = LoggerFactory.getLogger(Main.class);

    private final AppConfig config;
    private final MetricsRegistry metricsRegistry;
    private final MeterRegistry meterRegistry;
    private final ScheduledExecutorService scheduler;
    private final AtomicBoolean running = new AtomicBoolean(false);

    // Components
    private final Map<String, VenueClient> venueClients = new ConcurrentHashMap<>();
    private final Map<String, VenueQueue> venueQueues = new ConcurrentHashMap<>();
    private final QueueMonitor queueMonitor;
    private final Normalizer normalizer;
    private final ReorderBuffer reorderBuffer;
    private final EventDeduplicator deduplicator;
    private final Batcher batcher;
    private final KafkaPublisher kafkaPublisher;
    private final RedisPublisher redisPublisher;
    private final SnapshotPublisher snapshotPublisher;

    public Main(AppConfig config) {
        this.config = config;
        this.metricsRegistry = new MetricsRegistry(config.metrics().enabled());
        this.meterRegistry = metricsRegistry.getMeterRegistry();
        this.scheduler = Executors.newScheduledThreadPool(4, r -> {
            Thread t = new Thread(r, "main-scheduler");
            t.setDaemon(true);
            return t;
        });

        // Initialize components
        this.venueQueues = initializeVenueQueues();
        this.queueMonitor = new QueueMonitor(
                venueQueues, meterRegistry,
                config.fanIn().congestionThreshold(),
                config.fanIn().recoveryThreshold(),
                config.fanIn().queueCheckIntervalMs(),
                config.fanIn().sustainedCongestionMs());

        this.normalizer = new Normalizer(meterRegistry, queueMonitor);
        this.reorderBuffer = new ReorderBuffer(
                config.fanIn().reorderWindowMs() * 1_000_000, // Convert ms to ns
                10000 // Max buffer size
        );
        this.deduplicator = new EventDeduplicator(config.fanIn().deduplicatorCacheSize());

        DrainPolicy drainPolicy = new DrainPolicy.AdaptiveDrainPolicy(
                config.fanIn().minBatchSize(),
                config.fanIn().maxBatchSize(),
                0.7, // Target utilization
                100, // Max wait time
                10 // Min wait time
        );

        this.batcher = new Batcher(
                venueQueues, normalizer, reorderBuffer, deduplicator,
                drainPolicy, queueMonitor, meterRegistry);

        this.kafkaPublisher = new KafkaPublisher(
                config.kafka().bootstrapServers(),
                config.kafka().topic(),
                meterRegistry);

        this.redisPublisher = new RedisPublisher(
                config.redis().host(),
                config.redis().port(),
                config.redis().channelPrefix(),
                meterRegistry);

        this.snapshotPublisher = new SnapshotPublisher(
                100, // 100ms snapshot interval
                kafkaPublisher,
                redisPublisher,
                meterRegistry);
    }

    /**
     * Start the application
     */
    public void start() {
        if (running.compareAndSet(false, true)) {
            logger.info("Starting Market Data Fan-In service");

            try {
                // Start components
                queueMonitor.start();
                kafkaPublisher.start();
                redisPublisher.start();
                snapshotPublisher.start();
                batcher.start();

                // Start venue clients
                startVenueClients();

                // Start main processing loop
                startProcessingLoop();

                logger.info("Market Data Fan-In service started successfully");

            } catch (Exception e) {
                logger.error("Failed to start service: {}", e.getMessage(), e);
                stop();
                throw new RuntimeException("Failed to start service", e);
            }
        }
    }

    /**
     * Stop the application
     */
    public void stop() {
        if (running.compareAndSet(true, false)) {
            logger.info("Stopping Market Data Fan-In service");

            try {
                // Stop venue clients
                venueClients.values().forEach(VenueClient::stop);

                // Stop components
                snapshotPublisher.stop();
                redisPublisher.stop();
                kafkaPublisher.stop();
                batcher.stop();
                queueMonitor.stop();

                // Shutdown scheduler
                scheduler.shutdown();
                if (!scheduler.awaitTermination(10, TimeUnit.SECONDS)) {
                    scheduler.shutdownNow();
                }

                // Close metrics
                metricsRegistry.close();

                logger.info("Market Data Fan-In service stopped");

            } catch (Exception e) {
                logger.error("Error stopping service: {}", e.getMessage(), e);
            }
        }
    }

    /**
     * Initialize venue queues
     */
    private Map<String, VenueQueue> initializeVenueQueues() {
        Map<String, VenueQueue> queues = new HashMap<>();

        for (AppConfig.VenueConfig venueConfig : config.venues()) {
            VenueQueue queue = new VenueQueue(
                    venueConfig.name(),
                    config.fanIn().queueCapacityPerVenue(),
                    meterRegistry);
            queues.put(venueConfig.name(), queue);
        }

        return queues;
    }

    /**
     * Start venue clients
     */
    private void startVenueClients() {
        for (AppConfig.VenueConfig venueConfig : config.venues()) {
            VenueQueue queue = venueQueues.get(venueConfig.name());

            // Create appropriate parser
            var parser = switch (venueConfig.name().toUpperCase()) {
                case "BINANCE" -> new BinanceParser();
                case "OKX" -> new OkxParser();
                case "COINBASE", "COINBASE_PRO" -> new CoinbaseParser();
                default -> throw new IllegalArgumentException("Unknown venue: " + venueConfig.name());
            };

            VenueClient client = new VenueClient(
                    venueConfig.name(),
                    venueConfig.websocketUri(),
                    parser,
                    queue.getQueue(),
                    meterRegistry);

            venueClients.put(venueConfig.name(), client);
            client.start();

            logger.info("Started venue client for: {}", venueConfig.name());
        }
    }

    /**
     * Start the main processing loop
     */
    private void startProcessingLoop() {
        scheduler.scheduleWithFixedDelay(() -> {
            if (!running.get()) {
                return;
            }

            try {
                // Process a batch of events
                List<MdEvent> events = batcher.processBatch();

                if (!events.isEmpty()) {
                    // Update snapshot state
                    events.forEach(snapshotPublisher::updateSymbolState);

                    // Publish events
                    kafkaPublisher.publishBatch(events);
                    redisPublisher.publishBatch(events);

                    logger.debug("Processed and published {} events", events.size());
                }

            } catch (Exception e) {
                logger.error("Error in processing loop: {}", e.getMessage(), e);
            }
        }, 0, 1, TimeUnit.MILLISECONDS); // Process as fast as possible
    }

    /**
     * Get application statistics
     */
    public ApplicationStats getStats() {
        Map<String, VenueClient.ConnectionStats> clientStats = new HashMap<>();
        venueClients.forEach((name, client) -> clientStats.put(name, client.getStats()));

        Map<String, QueueStats> queueStats = new HashMap<>();
        venueQueues.forEach((name, queue) -> queueStats.put(name, queue.getStats()));

        return new ApplicationStats(
                running.get(),
                clientStats,
                queueStats,
                queueMonitor.getStats(),
                batcher.getStats(),
                kafkaPublisher.getStats(),
                redisPublisher.getStats(),
                snapshotPublisher.getStats());
    }

    /**
     * Application statistics record
     */
    public record ApplicationStats(
            boolean running,
            Map<String, VenueClient.ConnectionStats> clientStats,
            Map<String, QueueStats> queueStats,
            QueueMonitor.MonitoringStats monitoringStats,
            Batcher.BatcherStats batcherStats,
            KafkaPublisher.PublisherStats kafkaStats,
            RedisPublisher.PublisherStats redisStats,
            SnapshotPublisher.SnapshotStats snapshotStats) {
    }

    /**
     * Main entry point
     */
    public static void main(String[] args) {
        try {
            // Load configuration
            AppConfig config;
            if (args.length > 0) {
                config = ConfigLoader.load(args[0]);
            } else {
                try {
                    config = ConfigLoader.load("application.conf");
                } catch (Exception e) {
                    logger.warn("Failed to load application.conf, trying environment variables: {}", e.getMessage());
                    config = ConfigLoader.loadFromEnvironment();
                }
            }

            // Create and start application
            Main app = new Main(config);

            // Add shutdown hook
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                logger.info("Shutdown signal received");
                app.stop();
            }));

            // Start application
            app.start();

            // Keep running
            Thread.currentThread().join();

        } catch (Exception e) {
            logger.error("Failed to start application: {}", e.getMessage(), e);
            System.exit(1);
        }
    }
}
