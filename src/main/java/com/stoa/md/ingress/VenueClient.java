package com.stoa.md.ingress;

import com.stoa.md.model.RawEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * WebSocket client for a single venue using Java 21 virtual threads.
 * Handles connection management, reconnection with jitter, and backpressure.
 */
public class VenueClient {

    private static final Logger logger = LoggerFactory.getLogger(VenueClient.class);

    private final String venue;
    private final URI websocketUri;
    private final VenueParser parser;
    private final BlockingQueue<RawEvent> queue;
    private final MeterRegistry meterRegistry;

    private final HttpClient httpClient;
    private final ScheduledExecutorService scheduler;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean connected = new AtomicBoolean(false);
    private final AtomicLong reconnectAttempts = new AtomicLong(0);

    // Metrics
    private final Counter messagesReceived;
    private final Counter messagesDropped;
    private final Counter reconnects;
    private final Timer connectionLatency;
    private final Timer messageProcessingTime;

    private WebSocket webSocket;
    private CompletableFuture<WebSocket> connectionFuture;

    public VenueClient(String venue, URI websocketUri, VenueParser parser,
            BlockingQueue<RawEvent> queue, MeterRegistry meterRegistry) {
        this.venue = venue;
        this.websocketUri = websocketUri;
        this.parser = parser;
        this.queue = queue;
        this.meterRegistry = meterRegistry;

        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .build();

        this.scheduler = Executors.newScheduledThreadPool(2, r -> {
            Thread t = new Thread(r, "venue-client-" + venue);
            t.setDaemon(true);
            return t;
        });

        // Initialize metrics
        this.messagesReceived = Counter.builder("fanin_messages_received_total")
                .tag("venue", venue)
                .register(meterRegistry);

        this.messagesDropped = Counter.builder("fanin_messages_dropped_total")
                .tag("venue", venue)
                .register(meterRegistry);

        this.reconnects = Counter.builder("fanin_ws_reconnects_total")
                .tag("venue", venue)
                .register(meterRegistry);

        this.connectionLatency = Timer.builder("fanin_connection_latency_ms")
                .tag("venue", venue)
                .register(meterRegistry);

        this.messageProcessingTime = Timer.builder("fanin_message_processing_time_ms")
                .tag("venue", venue)
                .register(meterRegistry);
    }

    /**
     * Start the WebSocket connection
     */
    public void start() {
        if (running.compareAndSet(false, true)) {
            logger.info("Starting WebSocket client for venue: {}", venue);
            connect();
        }
    }

    /**
     * Stop the WebSocket connection
     */
    public void stop() {
        if (running.compareAndSet(true, false)) {
            logger.info("Stopping WebSocket client for venue: {}", venue);
            connected.set(false);

            if (webSocket != null) {
                webSocket.sendClose(WebSocket.NORMAL_CLOSURE, "Shutdown");
            }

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

    private void connect() {
        if (!running.get()) {
            return;
        }

        Timer.Sample sample = Timer.start(meterRegistry);
        try {
            logger.info("Connecting to WebSocket for venue: {} at {}", venue, websocketUri);

            connectionFuture = httpClient.newWebSocketBuilder()
                    .buildAsync(websocketUri, new VenueListener());

            connectionFuture.whenComplete((ws, throwable) -> {
                sample.stop(connectionLatency);
                if (throwable != null) {
                    logger.error("Failed to connect to venue {}: {}", venue, throwable.getMessage());
                    scheduleReconnect();
                } else {
                    logger.info("Connected to venue: {}", venue);
                    connected.set(true);
                    reconnectAttempts.set(0);
                }
            });

        } catch (Exception e) {
            sample.stop(connectionLatency);
            logger.error("Error connecting to venue {}: {}", venue, e.getMessage());
            scheduleReconnect();
        }
    }

    private void scheduleReconnect() {
        if (!running.get()) {
            return;
        }

        long attempts = reconnectAttempts.incrementAndGet();
        reconnects.increment();

        // Exponential backoff with jitter: 1s, 2s, 4s, 8s, 16s, 30s (max)
        long baseDelay = Math.min(1000L * (1L << Math.min(attempts - 1, 4)), 30000L);
        long jitter = (long) (baseDelay * 0.1 * Math.random());
        long delay = baseDelay + jitter;

        logger.info("Scheduling reconnect for venue {} in {}ms (attempt {})", venue, delay, attempts);

        scheduler.schedule(() -> {
            if (running.get()) {
                connect();
            }
        }, delay, TimeUnit.MILLISECONDS);
    }

    /**
     * WebSocket listener implementation
     */
    private class VenueListener implements WebSocket.Listener {

        @Override
        public void onOpen(WebSocket webSocket) {
            VenueClient.this.webSocket = webSocket;
            connected.set(true);
            logger.info("WebSocket opened for venue: {}", venue);
            webSocket.request(1);
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            return processMessage(data.toString().getBytes());
        }

        @Override
        public CompletionStage<?> onBinary(WebSocket webSocket, java.nio.ByteBuffer data, boolean last) {
            byte[] bytes = new byte[data.remaining()];
            data.get(bytes);
            return processMessage(bytes);
        }

        @Override
        public void onError(WebSocket webSocket, Throwable error) {
            logger.error("WebSocket error for venue {}: {}", venue, error.getMessage());
            connected.set(false);
            if (running.get()) {
                scheduleReconnect();
            }
        }

        @Override
        public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
            logger.info("WebSocket closed for venue {}: {} - {}", venue, statusCode, reason);
            connected.set(false);
            if (running.get()) {
                scheduleReconnect();
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<?> onPing(WebSocket webSocket, java.nio.ByteBuffer message) {
            logger.debug("Received ping from venue: {}", venue);
            webSocket.sendPong(message);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<?> onPong(WebSocket webSocket, java.nio.ByteBuffer message) {
            logger.debug("Received pong from venue: {}", venue);
            return CompletableFuture.completedFuture(null);
        }

        private CompletableFuture<?> processMessage(byte[] message) {
            Timer.Sample sample = Timer.start(meterRegistry);

            try {
                messagesReceived.increment();

                // Parse the message
                RawEvent event = parser.parse(venue, "default", message);
                if (event == null) {
                    // Message was ignored (e.g., heartbeat)
                    return CompletableFuture.completedFuture(null);
                }

                // Try to offer to queue with timeout
                boolean offered = queue.offer(event, 5, TimeUnit.MILLISECONDS);
                if (!offered) {
                    messagesDropped.increment();
                    logger.debug("Queue full, dropped message from venue: {}", venue);
                }

                return CompletableFuture.completedFuture(null);

            } catch (VenueParseException e) {
                logger.warn("Failed to parse message from venue {}: {}", venue, e.getMessage());
                messagesDropped.increment();
                return CompletableFuture.completedFuture(null);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return CompletableFuture.failedFuture(e);
            } catch (Exception e) {
                logger.error("Unexpected error processing message from venue {}: {}", venue, e.getMessage());
                messagesDropped.increment();
                return CompletableFuture.completedFuture(null);
            } finally {
                sample.stop(messageProcessingTime);
                webSocket.request(1);
            }
        }
    }

    /**
     * Check if the client is connected
     */
    public boolean isConnected() {
        return connected.get();
    }

    /**
     * Get the venue name
     */
    public String getVenue() {
        return venue;
    }

    /**
     * Get connection statistics
     */
    public ConnectionStats getStats() {
        return new ConnectionStats(
                venue,
                connected.get(),
                reconnectAttempts.get(),
                messagesReceived.count(),
                messagesDropped.count());
    }

    /**
     * Connection statistics record
     */
    public record ConnectionStats(
            String venue,
            boolean connected,
            long reconnectAttempts,
            double messagesReceived,
            double messagesDropped) {
    }
}
