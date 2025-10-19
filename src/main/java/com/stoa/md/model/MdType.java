package com.stoa.md.model;

/**
 * Market data event types.
 * Using enum for memory efficiency and type safety.
 */
public enum MdType {
    TRADE(0, "Trade execution"),
    BID(1, "Bid quote"),
    ASK(2, "Ask quote"),
    L2_DIFF(3, "Level 2 order book delta"),
    HEARTBEAT(4, "Heartbeat/ping"),
    GAP(5, "Sequence gap detected"),
    SNAPSHOT(6, "Order book snapshot"),
    UNKNOWN(99, "Unknown event type");

    private final int code;
    private final String description;

    MdType(int code, String description) {
        this.code = code;
        this.description = description;
    }

    public int getCode() {
        return code;
    }

    public String getDescription() {
        return description;
    }

    /**
     * Get MdType by code
     */
    public static MdType fromCode(int code) {
        for (MdType type : values()) {
            if (type.code == code) {
                return type;
            }
        }
        return UNKNOWN;
    }

    /**
     * Check if this is a quote type (bid/ask)
     */
    public boolean isQuote() {
        return this == BID || this == ASK;
    }

    /**
     * Check if this is a trade type
     */
    public boolean isTrade() {
        return this == TRADE;
    }

    /**
     * Check if this is a control message
     */
    public boolean isControl() {
        return this == HEARTBEAT || this == GAP;
    }

    /**
     * Check if this is order book related
     */
    public boolean isOrderBook() {
        return this == L2_DIFF || this == SNAPSHOT;
    }
}
