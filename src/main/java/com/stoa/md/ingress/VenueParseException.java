package com.stoa.md.ingress;

/**
 * Exception thrown when parsing venue-specific messages fails.
 */
public class VenueParseException extends Exception {

    private final String venue;
    private final String channel;
    private final byte[] message;

    public VenueParseException(String message, String venue, String channel, byte[] rawMessage) {
        super(String.format("Failed to parse message from venue %s, channel %s: %s",
                venue, channel, message));
        this.venue = venue;
        this.channel = channel;
        this.message = rawMessage;
    }

    public VenueParseException(String message, String venue, String channel, byte[] rawMessage, Throwable cause) {
        super(String.format("Failed to parse message from venue %s, channel %s: %s",
                venue, channel, message), cause);
        this.venue = venue;
        this.channel = channel;
        this.message = rawMessage;
    }

    public String getVenue() {
        return venue;
    }

    public String getChannel() {
        return channel;
    }

    public byte[] getRawMessage() {
        return message;
    }

    /**
     * Get a truncated version of the message for logging (first 100 bytes)
     */
    public String getTruncatedMessage() {
        if (message == null || message.length == 0) {
            return "null";
        }

        int maxLength = Math.min(100, message.length);
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < maxLength; i++) {
            sb.append(String.format("%02x", message[i]));
        }
        if (message.length > maxLength) {
            sb.append("...");
        }
        return sb.toString();
    }
}
