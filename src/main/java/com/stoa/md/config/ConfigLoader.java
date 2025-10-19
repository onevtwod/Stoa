package com.stoa.md.config;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Loads application configuration from HOCON files and environment variables.
 * Supports hot-reloading and environment-specific overrides.
 */
public class ConfigLoader {

    private static final Logger logger = LoggerFactory.getLogger(ConfigLoader.class);

    /**
     * Load configuration from file and environment
     * 
     * @param configPath Path to the configuration file
     * @return Loaded application configuration
     */
    public static AppConfig load(String configPath) {
        try {
            logger.info("Loading configuration from: {}", configPath);
            Config config = ConfigFactory.load(configPath);
            logger.info("Configuration loaded successfully from: {}", configPath);
            AppConfig appConfig = parseConfig(config);
            logger.info("Parsed configuration - Kafka: {}, Redis: {}",
                    appConfig.kafka().bootstrapServers(), appConfig.redis().host());
            return appConfig;
        } catch (Exception e) {
            logger.error("Failed to load configuration from {}: {}", configPath, e.getMessage(), e);
            logger.info("Using default configuration");
            return AppConfig.getDefault();
        }
    }

    /**
     * Load configuration from environment variables only
     * 
     * @return Loaded application configuration
     */
    public static AppConfig loadFromEnvironment() {
        try {
            Config config = ConfigFactory.systemEnvironment();
            return parseConfig(config);
        } catch (Exception e) {
            logger.error("Failed to load configuration from environment: {}", e.getMessage());
            logger.info("Using default configuration");
            return AppConfig.getDefault();
        }
    }

    /**
     * Parse configuration from Typesafe Config
     */
    private static AppConfig parseConfig(Config config) {
        List<AppConfig.VenueConfig> venues = parseVenues(config);
        AppConfig.FanInConfig fanIn = parseFanIn(config);
        AppConfig.KafkaConfig kafka = parseKafka(config);
        AppConfig.RedisConfig redis = parseRedis(config);
        AppConfig.MetricsConfig metrics = parseMetrics(config);
        AppConfig.ServerConfig server = parseServer(config);

        return new AppConfig(venues, fanIn, kafka, redis, metrics, server);
    }

    private static List<AppConfig.VenueConfig> parseVenues(Config config) {
        if (!config.hasPath("venues")) {
            return AppConfig.getDefault().venues();
        }

        return config.getConfigList("venues").stream()
                .map(ConfigLoader::parseVenue)
                .collect(Collectors.toList());
    }

    private static AppConfig.VenueConfig parseVenue(Config venueConfig) {
        String name = venueConfig.getString("name");
        URI websocketUri = URI.create(venueConfig.getString("ws"));

        List<String> channels = venueConfig.hasPath("channels") ? venueConfig.getStringList("channels") : List.of();

        List<String> symbols = venueConfig.hasPath("symbols") ? venueConfig.getStringList("symbols") : List.of();

        Map<String, String> auth = venueConfig.hasPath("auth") ? venueConfig.getConfig("auth").entrySet().stream()
                .collect(Collectors.toMap(
                        Map.Entry::getKey,
                        entry -> venueConfig.getString("auth." + entry.getKey())))
                : Map.of();

        int reconnectDelayMs = venueConfig.hasPath("reconnectDelayMs") ? venueConfig.getInt("reconnectDelayMs") : 1000;

        int maxReconnectAttempts = venueConfig.hasPath("maxReconnectAttempts")
                ? venueConfig.getInt("maxReconnectAttempts")
                : 10;

        return new AppConfig.VenueConfig(
                name, websocketUri, channels, symbols, auth,
                reconnectDelayMs, maxReconnectAttempts);
    }

    private static AppConfig.FanInConfig parseFanIn(Config config) {
        if (!config.hasPath("fanIn")) {
            return AppConfig.getDefault().fanIn();
        }

        Config fanInConfig = config.getConfig("fanIn");

        return new AppConfig.FanInConfig(
                fanInConfig.hasPath("queueCapacityPerVenue") ? fanInConfig.getInt("queueCapacityPerVenue") : 100000,
                fanInConfig.hasPath("reorderWindowMs") ? fanInConfig.getLong("reorderWindowMs") : 10,
                fanInConfig.hasPath("minBatch") ? fanInConfig.getInt("minBatch") : 512,
                fanInConfig.hasPath("maxBatch") ? fanInConfig.getInt("maxBatch") : 10000,
                fanInConfig.hasPath("congestionThreshold") ? fanInConfig.getDouble("congestionThreshold") : 0.7,
                fanInConfig.hasPath("recoveryThreshold") ? fanInConfig.getDouble("recoveryThreshold") : 0.5,
                fanInConfig.hasPath("queueCheckIntervalMs") ? fanInConfig.getLong("queueCheckIntervalMs") : 1000,
                fanInConfig.hasPath("sustainedCongestionMs") ? fanInConfig.getLong("sustainedCongestionMs") : 5000,
                fanInConfig.hasPath("deduplicatorCacheSize") ? fanInConfig.getInt("deduplicatorCacheSize") : 10000);
    }

    private static AppConfig.KafkaConfig parseKafka(Config config) {
        if (!config.hasPath("kafka")) {
            return AppConfig.getDefault().kafka();
        }

        Config kafkaConfig = config.getConfig("kafka");

        return new AppConfig.KafkaConfig(
                kafkaConfig.hasPath("bootstrap") ? kafkaConfig.getString("bootstrap") : "localhost:9092",
                kafkaConfig.hasPath("topic") ? kafkaConfig.getString("topic") : "marketdata.events",
                kafkaConfig.hasPath("acks") ? kafkaConfig.getString("acks") : "all",
                kafkaConfig.hasPath("lingerMs") ? kafkaConfig.getInt("lingerMs") : 5,
                kafkaConfig.hasPath("compression") ? kafkaConfig.getString("compression") : "lz4",
                kafkaConfig.hasPath("batchSize") ? kafkaConfig.getInt("batchSize") : 16384,
                kafkaConfig.hasPath("bufferMemory") ? kafkaConfig.getLong("bufferMemory") : 33554432,
                kafkaConfig.hasPath("retries") ? kafkaConfig.getInt("retries") : 3);
    }

    private static AppConfig.RedisConfig parseRedis(Config config) {
        if (!config.hasPath("redis")) {
            return AppConfig.getDefault().redis();
        }

        Config redisConfig = config.getConfig("redis");

        return new AppConfig.RedisConfig(
                redisConfig.hasPath("host") ? redisConfig.getString("host") : "localhost",
                redisConfig.hasPath("port") ? redisConfig.getInt("port") : 6379,
                redisConfig.hasPath("channelPrefix") ? redisConfig.getString("channelPrefix") : "md",
                redisConfig.hasPath("timeoutMs") ? redisConfig.getInt("timeoutMs") : 5000);
    }

    private static AppConfig.MetricsConfig parseMetrics(Config config) {
        if (!config.hasPath("metrics")) {
            return AppConfig.getDefault().metrics();
        }

        Config metricsConfig = config.getConfig("metrics");

        return new AppConfig.MetricsConfig(
                metricsConfig.hasPath("enabled") ? metricsConfig.getBoolean("enabled") : true,
                metricsConfig.hasPath("port") ? metricsConfig.getInt("port") : 9090,
                metricsConfig.hasPath("path") ? metricsConfig.getString("path") : "/metrics",
                metricsConfig.hasPath("stepMs") ? metricsConfig.getLong("stepMs") : 10000);
    }

    private static AppConfig.ServerConfig parseServer(Config config) {
        if (!config.hasPath("server")) {
            return AppConfig.getDefault().server();
        }

        Config serverConfig = config.getConfig("server");

        return new AppConfig.ServerConfig(
                serverConfig.hasPath("port") ? serverConfig.getInt("port") : 8080,
                serverConfig.hasPath("host") ? serverConfig.getString("host") : "0.0.0.0",
                serverConfig.hasPath("maxThreads") ? serverConfig.getInt("maxThreads") : 200,
                serverConfig.hasPath("shutdownTimeoutMs") ? serverConfig.getLong("shutdownTimeoutMs") : 30000);
    }
}
