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
 * Parser for OKX WebSocket messages.
 * Handles trades, books5, and other market data streams.
 */
public class OkxParser implements VenueParser {

    private static final Logger logger = LoggerFactory.getLogger(OkxParser.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public RawEvent parse(String venue, String channel, byte[] message) throws VenueParseException {
        try {
            String json = new String(message, StandardCharsets.UTF_8);
            JsonNode root = objectMapper.readTree(json);

            // OKX messages are arrays, first element is the data
            if (!root.isArray() || root.size() == 0) {
                logger.debug("OKX message is not an array or is empty");
                return null;
            }

            JsonNode data = root.get(0);

            // Handle different message types
            String argChannel = data.path("arg").path("channel").asText();
            String symbol = data.path("arg").path("instId").asText();

            if (symbol.isEmpty()) {
                logger.debug("No symbol found in OKX message");
                return null;
            }

            // Extract exchange timestamp (OKX uses ISO format)
            long exchangeTsMicros = 0;
            String tsStr = data.path("ts").asText();
            if (!tsStr.isEmpty()) {
                try {
                    exchangeTsMicros = Long.parseLong(tsStr) * 1000; // Convert ms to μs
                } catch (NumberFormatException e) {
                    logger.debug("Could not parse OKX timestamp: {}", tsStr);
                }
            }

            return new RawEvent(venue, argChannel, symbol, exchangeTsMicros,
                    System.nanoTime(), message);

        } catch (IOException e) {
            throw new VenueParseException("JSON parsing failed", venue, channel, message, e);
        } catch (Exception e) {
            throw new VenueParseException("Unexpected parsing error", venue, channel, message, e);
        }
    }

    @Override
    public boolean supports(String venue) {
        return "OKX".equalsIgnoreCase(venue);
    }

    @Override
    public String getMessageFormat() {
        return "JSON array: [{\"arg\":{\"channel\":\"...\",\"instId\":\"...\"},\"data\":[...],\"ts\":\"...\"}]";
    }

    @Override
    public boolean isHeartbeat(byte[] message) {
        try {
            String json = new String(message, StandardCharsets.UTF_8);
            JsonNode root = objectMapper.readTree(json);

            if (root.isArray() && root.size() > 0) {
                JsonNode data = root.get(0);
                return data.path("event").asText().equals("pong");
            }

            return false;
        } catch (Exception e) {
            return false;
        }
    }

    @Override
    public long extractSequence(byte[] message) {
        try {
            String json = new String(message, StandardCharsets.UTF_8);
            JsonNode root = objectMapper.readTree(json);

            if (root.isArray() && root.size() > 0) {
                JsonNode data = root.get(0);
                JsonNode dataArray = data.path("data");
                if (dataArray.isArray() && dataArray.size() > 0) {
                    return dataArray.get(0).path("seqId").asLong(0);
                }
            }

            return 0;
        } catch (Exception e) {
            return 0;
        }
    }

    @Override
    public long extractExchangeTimestamp(byte[] message) {
        try {
            String json = new String(message, StandardCharsets.UTF_8);
            JsonNode root = objectMapper.readTree(json);

            if (root.isArray() && root.size() > 0) {
                JsonNode data = root.get(0);
                String tsStr = data.path("ts").asText();
                if (!tsStr.isEmpty()) {
                    return Long.parseLong(tsStr) * 1000; // Convert ms to μs
                }
            }

            return 0;
        } catch (Exception e) {
            return 0;
        }
    }
}
