package com.stoa.md.queue;

/**
 * Queue statistics record for monitoring queue performance.
 */
public record QueueStats(
        String venue,
        int currentDepth,
        int capacity,
        double utilization,
        long totalOffered,
        long totalDropped,
        long totalDrained) {

    /**
     * Get the drop rate (0.0 to 1.0)
     */
    public double getDropRate() {
        long total = totalOffered;
        return total > 0 ? (double) totalDropped / total : 0.0;
    }

    /**
     * Get the throughput (events per second)
     */
    public double getThroughput() {
        return totalDrained; // This would need time tracking for actual rate
    }
}
