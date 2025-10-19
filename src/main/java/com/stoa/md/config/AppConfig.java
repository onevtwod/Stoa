package com.stoa.md.config;

import java.net.URI;
import java.util.List;
import java.util.Map;

/**
 * Application configuration for the market data fan-in service.
 * Contains all configuration for venues, queues, batching, and publishers.
 */
public record AppConfig(
        List<VenueConfig> venues,
        FanInConfig fanIn,
        KafkaConfig kafka,
        RedisConfig redis,
        MetricsConfig metrics,
        ServerConfig server) {

    /**
     * Venue configuration
     */
    public record VenueConfig(
            String name,
            URI websocketUri,
            List<String> channels,
            List<String> symbols,
            Map<String, String> auth,
            int reconnectDelayMs,
            int maxReconnectAttempts) {
    }

    /**
     * Fan-in processing configuration
     */
    public record FanInConfig(
            int queueCapacityPerVenue,
            long reorderWindowMs,
            int minBatchSize,
            int maxBatchSize,
            double congestionThreshold,
            double recoveryThreshold,
            long queueCheckIntervalMs,
            long sustainedCongestionMs,
            int deduplicatorCacheSize) {
    }

    /**
     * Kafka configuration
     */
    public record KafkaConfig(
            String bootstrapServers,
            String topic,
            String acks,
            int lingerMs,
            String compression,
            int batchSize,
            long bufferMemory,
            int retries) {
    }

    /**
     * Redis configuration
     */
    public record RedisConfig(
            String host,
            int port,
            String channelPrefix,
            int timeoutMs) {
    }

    /**
     * Metrics configuration
     */
    public record MetricsConfig(
            boolean enabled,
            int port,
            String path,
            long stepMs) {
    }

    /**
     * Server configuration
     */
    public record ServerConfig(
            int port,
            String host,
            int maxThreads,
            long shutdownTimeoutMs) {
    }

    /**
     * Get venue configuration by name
     */
    public VenueConfig getVenue(String name) {
        return venues.stream()
                .filter(v -> v.name().equalsIgnoreCase(name))
                .findFirst()
                .orElse(null);
    }

    /**
     * Get all venue names
     */
    public List<String> getVenueNames() {
        return venues.stream()
                .map(VenueConfig::name)
                .toList();
    }

    /**
     * Check if a venue is configured
     */
    public boolean hasVenue(String name) {
        return getVenue(name) != null;
    }

    /**
     * Get default configuration
     */
    public static AppConfig getDefault() {
        return new AppConfig(
                List.of(
                        new VenueConfig(
                                "BINANCE",
                                URI.create("wss://stream.binance.com:9443/ws"),
                                List.of("trades", "bookTicker", "depth@100ms"),
                                List.of("BTCUSDT", "ETHUSDT"),
                                Map.of(),
                                1000,
                                10),
                        new VenueConfig(
                                "OKX",
                                URI.create("wss://ws.okx.com:8443/ws/v5/public"),
                                List.of("trades", "books5"),
                                List.of("BTC-USDT", "ETH-USDT"),
                                Map.of(),
                                1000,
                                10)),
                new FanInConfig(
                        100000, // queueCapacityPerVenue
                        10, // reorderWindowMs
                        512, // minBatchSize
                        10000, // maxBatchSize
                        0.7, // congestionThreshold
                        0.5, // recoveryThreshold
                        1000, // queueCheckIntervalMs
                        5000, // sustainedCongestionMs
                        10000 // deduplicatorCacheSize
                ),
                new KafkaConfig(
                        "localhost:9092",
                        "marketdata.events",
                        "all",
                        5,
                        "lz4",
                        16384,
                        33554432,
                        3),
                new RedisConfig(
                        "localhost",
                        6379,
                        "md",
                        5000),
                new MetricsConfig(
                        true,
                        9090,
                        "/metrics",
                        10000),
                new ServerConfig(
                        8080,
                        "0.0.0.0",
                        200,
                        30000));
    }
}
