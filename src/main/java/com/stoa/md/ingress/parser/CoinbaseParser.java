package com.stoa.md.ingress.parser;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.stoa.md.ingress.VenueParseException;
import com.stoa.md.ingress.VenueParser;
import com.stoa.md.model.RawEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

/**
 * Parser for Coinbase Pro WebSocket messages.
 * Handles matches (trades), ticker, and level2 order book updates.
 */
public class CoinbaseParser implements VenueParser {

    private static final Logger logger = LoggerFactory.getLogger(CoinbaseParser.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public RawEvent parse(String venue, String channel, byte[] message) throws VenueParseException {
        try {
            String json = new String(message, StandardCharsets.UTF_8);
            JsonNode root = objectMapper.readTree(json);

            // Extract message type
            String type = root.path("type").asText();
            if (type.isEmpty()) {
                logger.debug("No type field in Coinbase message");
                return null;
            }

            // Handle different message types
            switch (type) {
                case "match":
                case "ticker":
                case "l2update":
                case "snapshot":
                    return parseMarketDataMessage(venue, channel, root, message);
                case "subscriptions":
                case "error":
                    logger.debug("Ignoring Coinbase {} message", type);
                    return null;
                default:
                    logger.debug("Unknown Coinbase message type: {}", type);
                    return null;
            }

        } catch (IOException e) {
            throw new VenueParseException("JSON parsing failed", venue, channel, message, e);
        } catch (Exception e) {
            throw new VenueParseException("Unexpected parsing error", venue, channel, message, e);
        }
    }

    private RawEvent parseMarketDataMessage(String venue, String channel, JsonNode root, byte[] message) {
        // Extract symbol
        String symbol = root.path("product_id").asText();
        if (symbol.isEmpty()) {
            logger.debug("No product_id in Coinbase message");
            return null;
        }

        // Extract exchange timestamp
        long exchangeTsMicros = 0;
        String timeStr = root.path("time").asText();
        if (!timeStr.isEmpty()) {
            try {
                // Coinbase uses ISO 8601 format, convert to microseconds
                exchangeTsMicros = java.time.Instant.parse(timeStr).toEpochMilli() * 1000;
            } catch (Exception e) {
                logger.debug("Could not parse Coinbase timestamp: {}", timeStr);
            }
        }

        return new RawEvent(venue, channel, symbol, exchangeTsMicros,
                System.nanoTime(), message);
    }

    @Override
    public boolean supports(String venue) {
        return "COINBASE".equalsIgnoreCase(venue) || "COINBASE_PRO".equalsIgnoreCase(venue);
    }

    @Override
    public String getMessageFormat() {
        return "JSON: {\"type\":\"match|ticker|l2update|snapshot\",\"product_id\":\"...\",\"time\":\"...\",...}";
    }

    @Override
    public boolean isHeartbeat(byte[] message) {
        try {
            String json = new String(message, StandardCharsets.UTF_8);
            JsonNode root = objectMapper.readTree(json);
            return root.path("type").asText().equals("heartbeat");
        } catch (Exception e) {
            return false;
        }
    }

    @Override
    public long extractSequence(byte[] message) {
        try {
            String json = new String(message, StandardCharsets.UTF_8);
            JsonNode root = objectMapper.readTree(json);
            return root.path("sequence").asLong(0);
        } catch (Exception e) {
            return 0;
        }
    }

    @Override
    public long extractExchangeTimestamp(byte[] message) {
        try {
            String json = new String(message, StandardCharsets.UTF_8);
            JsonNode root = objectMapper.readTree(json);
            String timeStr = root.path("time").asText();
            if (!timeStr.isEmpty()) {
                return java.time.Instant.parse(timeStr).toEpochMilli() * 1000;
            }
        } catch (Exception e) {
            // Ignore parsing errors
        }
        return 0;
    }
}
