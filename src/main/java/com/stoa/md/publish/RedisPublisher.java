package com.stoa.md.publish;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.stoa.md.model.MdEvent;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Redis publisher for ultra-low latency market data events.
 * Publishes to Redis pub/sub channels for real-time consumers.
 */
public class RedisPublisher {

    private static final Logger logger = LoggerFactory.getLogger(RedisPublisher.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    private final String host;
    private final int port;
    private final String channelPrefix;
    private final RedisClient redisClient;
    private StatefulRedisConnection<String, String> connection;
    private RedisAsyncCommands<String, String> asyncCommands;
    private final MeterRegistry meterRegistry;
    private final AtomicBoolean running = new AtomicBoolean(false);

    // Statistics
    private final AtomicLong totalPublished = new AtomicLong(0);
    private final AtomicLong totalErrors = new AtomicLong(0);

    // Metrics
    private final Counter eventsPublished;
    private final Counter publishErrors;
    private final Timer publishLatency;

    public RedisPublisher(String host, int port, String channelPrefix, MeterRegistry meterRegistry) {
        this.host = host;
        this.port = port;
        this.channelPrefix = channelPrefix;
        this.meterRegistry = meterRegistry;

        // Create Redis client (lazy connection)
        String redisUri = String.format("redis://%s:%d", host, port);
        this.redisClient = RedisClient.create(redisUri);
        this.connection = null; // Will be initialized lazily
        this.asyncCommands = null; // Will be initialized lazily

        // Initialize metrics
        this.eventsPublished = Counter.builder("fanin_redis_events_published_total")
                .register(meterRegistry);

        this.publishErrors = Counter.builder("fanin_redis_publish_errors_total")
                .register(meterRegistry);

        this.publishLatency = Timer.builder("fanin_redis_publish_latency_ms")
                .register(meterRegistry);
    }

    /**
     * Ensure Redis connection is established
     */
    private void ensureConnection() {
        if (connection == null) {
            try {
                this.connection = redisClient.connect();
                this.asyncCommands = connection.async();
                logger.info("Connected to Redis at {}:{}", host, port);
            } catch (Exception e) {
                logger.error("Failed to connect to Redis at {}:{}: {}", host, port, e.getMessage());
                throw new RuntimeException("Redis connection failed", e);
            }
        }
    }

    /**
     * Start the publisher
     */
    public void start() {
        if (running.compareAndSet(false, true)) {
            logger.info("Starting Redis publisher to {}:{}", host, port);
            // Don't connect immediately - use lazy connection
        }
    }

    /**
     * Stop the publisher
     */
    public void stop() {
        if (running.compareAndSet(true, false)) {
            logger.info("Stopping Redis publisher");
            if (connection != null) {
                connection.close();
            }
            redisClient.shutdown();
        }
    }

    /**
     * Publish a single event
     * 
     * @param event The event to publish
     * @return Future for the publish operation
     */
    public CompletableFuture<Void> publish(MdEvent event) {
        if (!running.get()) {
            return CompletableFuture.failedFuture(new IllegalStateException("Publisher not running"));
        }

        Timer.Sample sample = Timer.start(meterRegistry);

        try {
            ensureConnection();
            String channel = getChannelName(event);
            String message = serializeEvent(event);

            return asyncCommands.publish(channel, message)
                    .thenAccept(result -> {
                        sample.stop(publishLatency);
                        totalPublished.incrementAndGet();
                        eventsPublished.increment();
                        logger.debug("Published event to Redis channel {}: {} subscribers", channel, result);
                    })
                    .exceptionally(throwable -> {
                        sample.stop(publishLatency);
                        totalErrors.incrementAndGet();
                        publishErrors.increment();
                        logger.error("Failed to publish event to Redis: {}", throwable.getMessage());
                        return null;
                    })
                    .toCompletableFuture();

        } catch (Exception e) {
            sample.stop(publishLatency);
            totalErrors.incrementAndGet();
            publishErrors.increment();
            logger.error("Error publishing event to Redis: {}", e.getMessage());
            return CompletableFuture.failedFuture(e);
        }
    }

    /**
     * Publish a batch of events
     * 
     * @param events The events to publish
     * @return Future for the batch publish operation
     */
    public CompletableFuture<Void> publishBatch(List<MdEvent> events) {
        if (!running.get()) {
            return CompletableFuture.failedFuture(new IllegalStateException("Publisher not running"));
        }

        if (events.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }

        Timer.Sample sample = Timer.start(meterRegistry);

        try {
            ensureConnection();
            List<CompletableFuture<Void>> futures = events.stream()
                    .map(this::publish)
                    .toList();

            return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                    .whenComplete((result, throwable) -> {
                        sample.stop(publishLatency);

                        if (throwable != null) {
                            logger.error("Failed to publish batch to Redis: {}", throwable.getMessage());
                        } else {
                            logger.debug("Published batch of {} events to Redis", events.size());
                        }
                    });

        } catch (Exception e) {
            sample.stop(publishLatency);
            totalErrors.incrementAndGet();
            publishErrors.increment();
            logger.error("Error publishing batch to Redis: {}", e.getMessage());
            return CompletableFuture.failedFuture(e);
        }
    }

    /**
     * Get the channel name for an event
     */
    private String getChannelName(MdEvent event) {
        return String.format("%s:%s:%s", channelPrefix, event.venue(), event.symbol());
    }

    /**
     * Serialize an event to JSON
     */
    private String serializeEvent(MdEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (Exception e) {
            logger.error("Failed to serialize event: {}", e.getMessage());
            throw new RuntimeException("Serialization failed", e);
        }
    }

    /**
     * Get publisher statistics
     */
    public PublisherStats getStats() {
        return new PublisherStats(
                totalPublished.get(),
                totalErrors.get(),
                running.get());
    }

    /**
     * Check if the publisher is running
     */
    public boolean isRunning() {
        return running.get();
    }

    /**
     * Publisher statistics record
     */
    public record PublisherStats(
            long totalPublished,
            long totalErrors,
            boolean running) {

        /**
         * Get the error rate (0.0 to 1.0)
         */
        public double getErrorRate() {
            long total = totalPublished + totalErrors;
            return total > 0 ? (double) totalErrors / total : 0.0;
        }
    }
}
