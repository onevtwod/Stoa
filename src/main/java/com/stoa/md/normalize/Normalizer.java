package com.stoa.md.normalize;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.stoa.md.ingress.VenueParseException;
import com.stoa.md.model.MdEvent;
import com.stoa.md.model.MdType;
import com.stoa.md.model.RawEvent;
import com.stoa.md.queue.QueueMonitor;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Normalizes raw events from different venues into standardized MdEvent format.
 * Handles venue-specific parsing and supports different QoS modes.
 */
public class Normalizer {

    private static final Logger logger = LoggerFactory.getLogger(Normalizer.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    private final Map<String, VenueNormalizer> venueNormalizers;
    private final MeterRegistry meterRegistry;
    private final QueueMonitor queueMonitor;

    // Metrics
    private final Counter eventsNormalized;
    private final Counter normalizationErrors;
    private final Timer normalizationTime;

    public Normalizer(MeterRegistry meterRegistry, QueueMonitor queueMonitor) {
        this.meterRegistry = meterRegistry;
        this.queueMonitor = queueMonitor;
        this.venueNormalizers = new ConcurrentHashMap<>();

        // Initialize metrics
        this.eventsNormalized = Counter.builder("fanin_events_normalized_total")
                .register(meterRegistry);

        this.normalizationErrors = Counter.builder("fanin_normalization_errors_total")
                .register(meterRegistry);

        this.normalizationTime = Timer.builder("fanin_normalization_time_ms")
                .register(meterRegistry);

        // Initialize venue normalizers
        initializeVenueNormalizers();
    }

    private void initializeVenueNormalizers() {
        venueNormalizers.put("BINANCE", new BinanceNormalizer());
        venueNormalizers.put("OKX", new OkxNormalizer());
        venueNormalizers.put("COINBASE", new CoinbaseNormalizer());
        venueNormalizers.put("COINBASE_PRO", new CoinbaseNormalizer());
    }

    /**
     * Normalize a raw event into MdEvent
     * 
     * @param rawEvent The raw event to normalize
     * @return List of normalized events (may be empty if event should be ignored)
     */
    public List<MdEvent> normalize(RawEvent rawEvent) {
        Timer.Sample sample = Timer.start(meterRegistry);

        try {
            VenueNormalizer normalizer = venueNormalizers.get(rawEvent.venue());
            if (normalizer == null) {
                logger.warn("No normalizer found for venue: {}", rawEvent.venue());
                normalizationErrors.increment();
                return List.of();
            }

            // Check if venue is in congested mode
            boolean congested = queueMonitor.isCongested(rawEvent.venue());

            List<MdEvent> events = normalizer.normalize(rawEvent, congested);

            eventsNormalized.increment();
            return events;

        } catch (Exception e) {
            logger.error("Error normalizing event from venue {}: {}", rawEvent.venue(), e.getMessage());
            normalizationErrors.increment();
            return List.of();
        } finally {
            sample.stop(normalizationTime);
        }
    }

    /**
     * Interface for venue-specific normalizers
     */
    private interface VenueNormalizer {
        List<MdEvent> normalize(RawEvent rawEvent, boolean congested) throws Exception;
    }

    /**
     * Binance normalizer
     */
    private class BinanceNormalizer implements VenueNormalizer {

        @Override
        public List<MdEvent> normalize(RawEvent rawEvent, boolean congested) throws Exception {
            String json = new String(rawEvent.payload(), StandardCharsets.UTF_8);
            JsonNode root = objectMapper.readTree(json);

            // Handle stream wrapper format
            if (root.has("stream") && root.has("data")) {
                return normalizeStreamMessage(rawEvent, root, congested);
            } else {
                return normalizeDirectMessage(rawEvent, root, congested);
            }
        }

        private List<MdEvent> normalizeStreamMessage(RawEvent rawEvent, JsonNode root, boolean congested)
                throws Exception {
            String stream = root.path("stream").asText();
            JsonNode data = root.path("data");

            // Extract symbol from stream name
            String symbol = extractSymbolFromStream(stream);
            if (symbol == null) {
                return List.of();
            }

            // Determine event type from stream
            if (stream.contains("@trade")) {
                return normalizeTrade(rawEvent, data, symbol, congested);
            } else if (stream.contains("@bookTicker")) {
                return normalizeBookTicker(rawEvent, data, symbol, congested);
            } else if (stream.contains("@depth")) {
                return normalizeDepth(rawEvent, data, symbol, congested);
            }

            return List.of();
        }

        private List<MdEvent> normalizeDirectMessage(RawEvent rawEvent, JsonNode root, boolean congested)
                throws Exception {
            // Handle direct messages like pings
            if (root.has("ping")) {
                return List.of(); // Ignore ping messages
            }

            return List.of();
        }

        private List<MdEvent> normalizeTrade(RawEvent rawEvent, JsonNode data, String symbol, boolean congested)
                throws Exception {
            double price = data.path("p").asDouble(0.0);
            double quantity = data.path("q").asDouble(0.0);

            if (price > 0 && quantity > 0) {
                return List.of(MdEvent.trade(rawEvent.venue(), symbol, price, quantity,
                        rawEvent.recvTsNanos(), rawEvent.exchangeTsMicros()));
            }

            return List.of();
        }

        private List<MdEvent> normalizeBookTicker(RawEvent rawEvent, JsonNode data, String symbol, boolean congested)
                throws Exception {
            List<MdEvent> events = new ArrayList<>();

            double bidPrice = data.path("b").asDouble(0.0);
            double bidQty = data.path("B").asDouble(0.0);
            double askPrice = data.path("a").asDouble(0.0);
            double askQty = data.path("A").asDouble(0.0);

            if (bidPrice > 0 && bidQty > 0) {
                events.add(MdEvent.bid(rawEvent.venue(), symbol, bidPrice, bidQty,
                        rawEvent.recvTsNanos(), rawEvent.exchangeTsMicros()));
            }

            if (askPrice > 0 && askQty > 0) {
                events.add(MdEvent.ask(rawEvent.venue(), symbol, askPrice, askQty,
                        rawEvent.recvTsNanos(), rawEvent.exchangeTsMicros()));
            }

            return events;
        }

        private List<MdEvent> normalizeDepth(RawEvent rawEvent, JsonNode data, String symbol, boolean congested)
                throws Exception {
            // In congested mode, skip depth updates to reduce load
            if (congested) {
                return List.of();
            }

            // For now, just return a heartbeat for depth updates
            // In a full implementation, this would parse the order book delta
            return List.of(MdEvent.heartbeat(rawEvent.venue(), symbol, rawEvent.recvTsNanos()));
        }

        private String extractSymbolFromStream(String stream) {
            if (stream == null || stream.isEmpty()) {
                return null;
            }

            int atIndex = stream.indexOf('@');
            if (atIndex > 0) {
                return stream.substring(0, atIndex).toUpperCase();
            }

            return null;
        }
    }

    /**
     * OKX normalizer
     */
    private class OkxNormalizer implements VenueNormalizer {

        @Override
        public List<MdEvent> normalize(RawEvent rawEvent, boolean congested) throws Exception {
            String json = new String(rawEvent.payload(), StandardCharsets.UTF_8);
            JsonNode root = objectMapper.readTree(json);

            if (!root.isArray() || root.size() == 0) {
                return List.of();
            }

            JsonNode data = root.get(0);
            String channel = data.path("arg").path("channel").asText();
            String symbol = data.path("arg").path("instId").asText();

            if (symbol.isEmpty()) {
                return List.of();
            }

            // Handle different channel types
            if (channel.equals("trades")) {
                return normalizeTrades(rawEvent, data, symbol, congested);
            } else if (channel.equals("books5")) {
                return normalizeBooks5(rawEvent, data, symbol, congested);
            }

            return List.of();
        }

        private List<MdEvent> normalizeTrades(RawEvent rawEvent, JsonNode data, String symbol, boolean congested)
                throws Exception {
            List<MdEvent> events = new ArrayList<>();
            JsonNode trades = data.path("data");

            if (trades.isArray()) {
                for (JsonNode trade : trades) {
                    double price = trade.path("px").asDouble(0.0);
                    double quantity = trade.path("sz").asDouble(0.0);

                    if (price > 0 && quantity > 0) {
                        events.add(MdEvent.trade(rawEvent.venue(), symbol, price, quantity,
                                rawEvent.recvTsNanos(), rawEvent.exchangeTsMicros()));
                    }
                }
            }

            return events;
        }

        private List<MdEvent> normalizeBooks5(RawEvent rawEvent, JsonNode data, String symbol, boolean congested)
                throws Exception {
            List<MdEvent> events = new ArrayList<>();
            JsonNode books = data.path("data");

            if (books.isArray() && books.size() > 0) {
                JsonNode book = books.get(0);
                JsonNode bids = book.path("bids");
                JsonNode asks = book.path("asks");

                // Process bids
                if (bids.isArray()) {
                    for (JsonNode bid : bids) {
                        if (bid.isArray() && bid.size() >= 2) {
                            double price = bid.get(0).asDouble(0.0);
                            double quantity = bid.get(1).asDouble(0.0);

                            if (price > 0 && quantity > 0) {
                                events.add(MdEvent.bid(rawEvent.venue(), symbol, price, quantity,
                                        rawEvent.recvTsNanos(), rawEvent.exchangeTsMicros()));
                            }
                        }
                    }
                }

                // Process asks
                if (asks.isArray()) {
                    for (JsonNode ask : asks) {
                        if (ask.isArray() && ask.size() >= 2) {
                            double price = ask.get(0).asDouble(0.0);
                            double quantity = ask.get(1).asDouble(0.0);

                            if (price > 0 && quantity > 0) {
                                events.add(MdEvent.ask(rawEvent.venue(), symbol, price, quantity,
                                        rawEvent.recvTsNanos(), rawEvent.exchangeTsMicros()));
                            }
                        }
                    }
                }
            }

            return events;
        }
    }

    /**
     * Coinbase normalizer
     */
    private class CoinbaseNormalizer implements VenueNormalizer {

        @Override
        public List<MdEvent> normalize(RawEvent rawEvent, boolean congested) throws Exception {
            String json = new String(rawEvent.payload(), StandardCharsets.UTF_8);
            JsonNode root = objectMapper.readTree(json);

            String type = root.path("type").asText();
            String symbol = root.path("product_id").asText();

            if (symbol.isEmpty()) {
                return List.of();
            }

            switch (type) {
                case "match":
                    return normalizeMatch(rawEvent, root, symbol, congested);
                case "ticker":
                    return normalizeTicker(rawEvent, root, symbol, congested);
                case "l2update":
                    return normalizeL2Update(rawEvent, root, symbol, congested);
                default:
                    return List.of();
            }
        }

        private List<MdEvent> normalizeMatch(RawEvent rawEvent, JsonNode data, String symbol, boolean congested)
                throws Exception {
            double price = data.path("price").asDouble(0.0);
            double quantity = data.path("size").asDouble(0.0);

            if (price > 0 && quantity > 0) {
                return List.of(MdEvent.trade(rawEvent.venue(), symbol, price, quantity,
                        rawEvent.recvTsNanos(), rawEvent.exchangeTsMicros()));
            }

            return List.of();
        }

        private List<MdEvent> normalizeTicker(RawEvent rawEvent, JsonNode data, String symbol, boolean congested)
                throws Exception {
            List<MdEvent> events = new ArrayList<>();

            double bidPrice = data.path("best_bid").asDouble(0.0);
            double bidQty = data.path("best_bid_size").asDouble(0.0);
            double askPrice = data.path("best_ask").asDouble(0.0);
            double askQty = data.path("best_ask_size").asDouble(0.0);

            if (bidPrice > 0 && bidQty > 0) {
                events.add(MdEvent.bid(rawEvent.venue(), symbol, bidPrice, bidQty,
                        rawEvent.recvTsNanos(), rawEvent.exchangeTsMicros()));
            }

            if (askPrice > 0 && askQty > 0) {
                events.add(MdEvent.ask(rawEvent.venue(), symbol, askPrice, askQty,
                        rawEvent.recvTsNanos(), rawEvent.exchangeTsMicros()));
            }

            return events;
        }

        private List<MdEvent> normalizeL2Update(RawEvent rawEvent, JsonNode data, String symbol, boolean congested)
                throws Exception {
            // In congested mode, skip L2 updates to reduce load
            if (congested) {
                return List.of();
            }

            // For now, just return a heartbeat for L2 updates
            // In a full implementation, this would parse the order book delta
            return List.of(MdEvent.heartbeat(rawEvent.venue(), symbol, rawEvent.recvTsNanos()));
        }
    }
}
