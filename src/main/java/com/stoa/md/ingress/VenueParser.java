package com.stoa.md.ingress;

import com.stoa.md.model.RawEvent;

/**
 * Interface for parsing venue-specific WebSocket messages into RawEvents.
 * Each venue implementation handles its own message format and timestamp
 * extraction.
 */
public interface VenueParser {

    /**
     * Parse a raw WebSocket message into a RawEvent
     * 
     * @param venue   The venue identifier
     * @param channel The channel/subscription identifier
     * @param message The raw message payload
     * @return Parsed RawEvent, or null if message should be ignored
     * @throws VenueParseException if message cannot be parsed
     */
    RawEvent parse(String venue, String channel, byte[] message) throws VenueParseException;

    /**
     * Check if this parser supports the given venue
     * 
     * @param venue The venue identifier
     * @return true if this parser can handle the venue
     */
    boolean supports(String venue);

    /**
     * Get the expected message format for this venue
     * 
     * @return Description of the message format
     */
    String getMessageFormat();

    /**
     * Check if the message is a heartbeat/ping message
     * 
     * @param message The raw message
     * @return true if this is a heartbeat message
     */
    default boolean isHeartbeat(byte[] message) {
        return false;
    }

    /**
     * Extract sequence number from message (if available)
     * 
     * @param message The raw message
     * @return Sequence number, or 0 if not available
     */
    default long extractSequence(byte[] message) {
        return 0;
    }

    /**
     * Extract exchange timestamp from message (if available)
     * 
     * @param message The raw message
     * @return Exchange timestamp in microseconds, or 0 if not available
     */
    default long extractExchangeTimestamp(byte[] message) {
        return 0;
    }
}
