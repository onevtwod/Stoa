package com.stoa.md.model;

import java.time.Instant;

/**
 * Normalized market data event.
 * Immutable record for GC efficiency and thread safety.
 */
public record MdEvent(
        long recvTsNanos, // Monotonic receive timestamp
        long exchTsMicros, // Exchange timestamp (0 if not available)
        String venue, // Exchange venue identifier
        String symbol, // Trading symbol
        MdType type, // Event type
        double price, // Price (0.0 if not applicable)
        double quantity, // Quantity (0.0 if not applicable)
        byte[] body, // Optional: packed delta for L2 or additional data
        int sequence // Sequence number (0 if not available)
) {

    /**
     * Create a trade event
     */
    public static MdEvent trade(String venue, String symbol, double price, double quantity,
            long recvTsNanos, long exchTsMicros) {
        return new MdEvent(recvTsNanos, exchTsMicros, venue, symbol, MdType.TRADE,
                price, quantity, null, 0);
    }

    /**
     * Create a bid quote event
     */
    public static MdEvent bid(String venue, String symbol, double price, double quantity,
            long recvTsNanos, long exchTsMicros) {
        return new MdEvent(recvTsNanos, exchTsMicros, venue, symbol, MdType.BID,
                price, quantity, null, 0);
    }

    /**
     * Create an ask quote event
     */
    public static MdEvent ask(String venue, String symbol, double price, double quantity,
            long recvTsNanos, long exchTsMicros) {
        return new MdEvent(recvTsNanos, exchTsMicros, venue, symbol, MdType.ASK,
                price, quantity, null, 0);
    }

    /**
     * Create a heartbeat event
     */
    public static MdEvent heartbeat(String venue, String symbol, long recvTsNanos) {
        return new MdEvent(recvTsNanos, 0, venue, symbol, MdType.HEARTBEAT, 0.0, 0.0, null, 0);
    }

    /**
     * Create a gap event
     */
    public static MdEvent gap(String venue, String symbol, long recvTsNanos, int sequence) {
        return new MdEvent(recvTsNanos, 0, venue, symbol, MdType.GAP, 0.0, 0.0, null, sequence);
    }

    /**
     * Create an L2 diff event
     */
    public static MdEvent l2Diff(String venue, String symbol, byte[] body,
            long recvTsNanos, long exchTsMicros, int sequence) {
        return new MdEvent(recvTsNanos, exchTsMicros, venue, symbol, MdType.L2_DIFF,
                0.0, 0.0, body, sequence);
    }

    /**
     * Get exchange timestamp as Instant (if available)
     */
    public Instant getExchangeInstant() {
        return exchTsMicros > 0 ? Instant.ofEpochSecond(exchTsMicros / 1_000_000, (exchTsMicros % 1_000_000) * 1000)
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
        return exchTsMicros > 0;
    }

    /**
     * Check if this event has sequence number
     */
    public boolean hasSequence() {
        return sequence > 0;
    }

    /**
     * Get a key for partitioning (venue|symbol)
     */
    public String getPartitionKey() {
        return venue + "|" + symbol;
    }

    /**
     * Check if this is a price update (trade or quote)
     */
    public boolean isPriceUpdate() {
        return type.isTrade() || type.isQuote();
    }

    @Override
    public String toString() {
        return String.format("MdEvent{venue='%s', symbol='%s', type=%s, " +
                "price=%.8f, qty=%.8f, recvTs=%d, exchTs=%d, seq=%d}",
                venue, symbol, type, price, quantity, recvTsNanos, exchTsMicros, sequence);
    }
}
