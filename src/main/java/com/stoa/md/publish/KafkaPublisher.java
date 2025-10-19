package com.stoa.md.publish;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.stoa.md.model.MdEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Kafka publisher for market data events.
 * Handles async publishing with batching and error handling.
 */
public class KafkaPublisher {

    private static final Logger logger = LoggerFactory.getLogger(KafkaPublisher.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    private final String topic;
    private final Producer<String, String> producer;
    private final MeterRegistry meterRegistry;
    private final AtomicBoolean running = new AtomicBoolean(false);

    // Statistics
    private final AtomicLong totalPublished = new AtomicLong(0);
    private final AtomicLong totalErrors = new AtomicLong(0);

    // Metrics
    private final Counter eventsPublished;
    private final Counter publishErrors;
    private final Timer publishLatency;

    public KafkaPublisher(String bootstrapServers, String topic, MeterRegistry meterRegistry) {
        this.topic = topic;
        this.meterRegistry = meterRegistry;

        // Configure Kafka producer
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // Performance tuning
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");

        // Reliability
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);

        this.producer = new KafkaProducer<>(props);

        // Initialize metrics
        this.eventsPublished = Counter.builder("fanin_kafka_events_published_total")
                .register(meterRegistry);

        this.publishErrors = Counter.builder("fanin_kafka_publish_errors_total")
                .register(meterRegistry);

        this.publishLatency = Timer.builder("fanin_kafka_publish_latency_ms")
                .register(meterRegistry);
    }

    /**
     * Start the publisher
     */
    public void start() {
        if (running.compareAndSet(false, true)) {
            logger.info("Starting Kafka publisher for topic: {}", topic);
        }
    }

    /**
     * Stop the publisher
     */
    public void stop() {
        if (running.compareAndSet(true, false)) {
            logger.info("Stopping Kafka publisher");
            producer.close();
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
            String key = event.getPartitionKey();
            String value = serializeEvent(event);

            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);

            Future<RecordMetadata> future = producer.send(record, (metadata, exception) -> {
                sample.stop(publishLatency);

                if (exception != null) {
                    logger.error("Failed to publish event to Kafka: {}", exception.getMessage());
                    totalErrors.incrementAndGet();
                    publishErrors.increment();
                } else {
                    totalPublished.incrementAndGet();
                    eventsPublished.increment();
                    logger.debug("Published event to Kafka: partition={}, offset={}",
                            metadata.partition(), metadata.offset());
                }
            });

            return CompletableFuture.runAsync(() -> {
                try {
                    future.get();
                } catch (Exception e) {
                    throw new RuntimeException("Failed to publish event", e);
                }
            });

        } catch (Exception e) {
            sample.stop(publishLatency);
            totalErrors.incrementAndGet();
            publishErrors.increment();
            logger.error("Error publishing event to Kafka: {}", e.getMessage());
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
            List<CompletableFuture<Void>> futures = events.stream()
                    .map(this::publish)
                    .toList();

            return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                    .whenComplete((result, throwable) -> {
                        sample.stop(publishLatency);

                        if (throwable != null) {
                            logger.error("Failed to publish batch to Kafka: {}", throwable.getMessage());
                        } else {
                            logger.debug("Published batch of {} events to Kafka", events.size());
                        }
                    });

        } catch (Exception e) {
            sample.stop(publishLatency);
            totalErrors.incrementAndGet();
            publishErrors.increment();
            logger.error("Error publishing batch to Kafka: {}", e.getMessage());
            return CompletableFuture.failedFuture(e);
        }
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
