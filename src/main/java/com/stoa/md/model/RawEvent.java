package com.stoa.md.model;

import java.time.Instant;

/**
 * Raw event from WebSocket ingress before normalization.
 * Immutable record for GC efficiency.
 */
public record RawEvent(
        String venue,
        String channel,
        String symbol,
        long exchangeTsMicros, // Exchange timestamp in microseconds (0 if not available)
        long recvTsNanos, // Local receive timestamp in nanoseconds (monotonic)
        byte[] payload // Raw payload from venue (untouched)
) {

    /**
     * Create a RawEvent with current timestamp
     */
    public static RawEvent withCurrentTime(String venue, String channel, String symbol, byte[] payload) {
        return new RawEvent(venue, channel, symbol, 0, System.nanoTime(), payload);
    }

    /**
     * Create a RawEvent with exchange timestamp
     */
    public static RawEvent withExchangeTime(String venue, String channel, String symbol,
            long exchangeTsMicros, byte[] payload) {
        return new RawEvent(venue, channel, symbol, exchangeTsMicros, System.nanoTime(), payload);
    }

    /**
     * Get exchange timestamp as Instant (if available)
     */
    public Instant getExchangeInstant() {
        return exchangeTsMicros > 0
                ? Instant.ofEpochSecond(exchangeTsMicros / 1_000_000, (exchangeTsMicros % 1_000_000) * 1000)
                : null;
    }

    /**
     * Get receive timestamp as Instant
     */
    public Instant getRecvInstant() {
        return Instant.ofEpochSecond(recvTsNanos / 1_000_000_000, recvTsNanos % 1_000_000_000);
    }

    /**
     * Check if this event has exchange timestamp
     */
    public boolean hasExchangeTimestamp() {
        return exchangeTsMicros > 0;
    }

    @Override
    public String toString() {
        return String.format("RawEvent{venue='%s', channel='%s', symbol='%s', " +
                "exchTs=%d, recvTs=%d, payloadSize=%d}",
                venue, channel, symbol, exchangeTsMicros, recvTsNanos,
                payload != null ? payload.length : 0);
    }
}
