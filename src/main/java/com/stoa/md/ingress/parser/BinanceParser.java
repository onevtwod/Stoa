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
 * Parser for Binance WebSocket messages.
 * Handles trades, bookTicker, and depth streams.
 */
public class BinanceParser implements VenueParser {

    private static final Logger logger = LoggerFactory.getLogger(BinanceParser.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public RawEvent parse(String venue, String channel, byte[] message) throws VenueParseException {
        try {
            String json = new String(message, StandardCharsets.UTF_8);
            JsonNode root = objectMapper.readTree(json);

            // Extract common fields
            String stream = root.path("stream").asText();
            JsonNode data = root.path("data");

            if (data.isMissingNode()) {
                // Handle direct messages (not wrapped in stream format)
                return parseDirectMessage(venue, channel, root);
            }

            // Extract symbol from stream name (e.g., "btcusdt@trade" -> "BTCUSDT")
            String symbol = extractSymbolFromStream(stream);
            if (symbol == null) {
                logger.debug("Could not extract symbol from stream: {}", stream);
                return null;
            }

            // Extract exchange timestamp
            long exchangeTsMicros = data.path("E").asLong(0) * 1000; // Convert ms to μs

            return new RawEvent(venue, channel, symbol, exchangeTsMicros,
                    System.nanoTime(), message);

        } catch (IOException e) {
            throw new VenueParseException("JSON parsing failed", venue, channel, message, e);
        } catch (Exception e) {
            throw new VenueParseException("Unexpected parsing error", venue, channel, message, e);
        }
    }

    private RawEvent parseDirectMessage(String venue, String channel, JsonNode root) throws VenueParseException {
        // Handle direct messages like pings
        if (root.has("ping")) {
            return null; // Ignore ping messages
        }

        // Try to extract symbol from various fields
        String symbol = root.path("s").asText();
        if (symbol.isEmpty()) {
            symbol = root.path("symbol").asText();
        }

        if (symbol.isEmpty()) {
            logger.debug("No symbol found in direct message");
            return null;
        }

        // Extract exchange timestamp
        long exchangeTsMicros = root.path("E").asLong(0) * 1000; // Convert ms to μs

        return new RawEvent(venue, channel, symbol, exchangeTsMicros,
                System.nanoTime(), root.toString().getBytes(StandardCharsets.UTF_8));
    }

    private String extractSymbolFromStream(String stream) {
        if (stream == null || stream.isEmpty()) {
            return null;
        }

        // Stream format: "symbol@channel" (e.g., "btcusdt@trade")
        int atIndex = stream.indexOf('@');
        if (atIndex > 0) {
            return stream.substring(0, atIndex).toUpperCase();
        }

        return null;
    }

    @Override
    public boolean supports(String venue) {
        return "BINANCE".equalsIgnoreCase(venue);
    }

    @Override
    public String getMessageFormat() {
        return "JSON with stream wrapper: {\"stream\":\"symbol@channel\",\"data\":{...}}";
    }

    @Override
    public boolean isHeartbeat(byte[] message) {
        try {
            String json = new String(message, StandardCharsets.UTF_8);
            JsonNode root = objectMapper.readTree(json);
            return root.has("ping") || root.has("pong");
        } catch (Exception e) {
            return false;
        }
    }

    @Override
    public long extractSequence(byte[] message) {
        try {
            String json = new String(message, StandardCharsets.UTF_8);
            JsonNode root = objectMapper.readTree(json);
            JsonNode data = root.path("data");
            return data.path("u").asLong(0); // Update ID for order book updates
        } catch (Exception e) {
            return 0;
        }
    }

    @Override
    public long extractExchangeTimestamp(byte[] message) {
        try {
            String json = new String(message, StandardCharsets.UTF_8);
            JsonNode root = objectMapper.readTree(json);
            JsonNode data = root.path("data");
            return data.path("E").asLong(0) * 1000; // Convert ms to μs
        } catch (Exception e) {
            return 0;
        }
    }
}
