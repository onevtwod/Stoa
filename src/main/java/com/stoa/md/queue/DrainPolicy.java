package com.stoa.md.queue;

import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Policy for draining events from venue queues.
 * Determines batch sizes and timing based on queue conditions.
 */
public interface DrainPolicy {

    /**
     * Calculate the optimal batch size for draining
     * 
     * @param queueStats           Current queue statistics
     * @param lastBatchSize        Size of the last batch processed
     * @param lastProcessingTimeMs Time taken to process the last batch
     * @return Recommended batch size
     */
    int calculateBatchSize(QueueStats queueStats, int lastBatchSize, long lastProcessingTimeMs);

    /**
     * Calculate the maximum wait time before forcing a drain
     * 
     * @param queueStats Current queue statistics
     * @return Wait time in milliseconds
     */
    long calculateMaxWaitTime(QueueStats queueStats);

    /**
     * Check if a drain should be forced based on queue conditions
     * 
     * @param queueStats Current queue statistics
     * @return true if drain should be forced
     */
    boolean shouldForceDrain(QueueStats queueStats);

    /**
     * Adaptive drain policy that adjusts batch size based on queue depth and
     * processing time
     */
    class AdaptiveDrainPolicy implements DrainPolicy {

        private final int minBatchSize;
        private final int maxBatchSize;
        private final double targetUtilization;
        private final long maxWaitTimeMs;
        private final long minWaitTimeMs;

        public AdaptiveDrainPolicy(int minBatchSize, int maxBatchSize,
                double targetUtilization, long maxWaitTimeMs, long minWaitTimeMs) {
            this.minBatchSize = minBatchSize;
            this.maxBatchSize = maxBatchSize;
            this.targetUtilization = targetUtilization;
            this.maxWaitTimeMs = maxWaitTimeMs;
            this.minWaitTimeMs = minWaitTimeMs;
        }

        @Override
        public int calculateBatchSize(QueueStats queueStats, int lastBatchSize, long lastProcessingTimeMs) {
            double utilization = queueStats.utilization();
            int currentDepth = queueStats.currentDepth();

            // Base batch size on queue utilization
            int baseBatchSize;
            if (utilization > 0.8) {
                // High utilization - use larger batches
                baseBatchSize = Math.min(maxBatchSize, currentDepth / 2);
            } else if (utilization > 0.5) {
                // Medium utilization - moderate batches
                baseBatchSize = Math.min(maxBatchSize, currentDepth / 4);
            } else {
                // Low utilization - smaller batches for lower latency
                baseBatchSize = Math.max(minBatchSize, currentDepth / 8);
            }

            // Adjust based on processing time
            if (lastProcessingTimeMs > 50) {
                // Processing is slow, reduce batch size
                baseBatchSize = Math.max(minBatchSize, baseBatchSize / 2);
            } else if (lastProcessingTimeMs < 10 && utilization > 0.3) {
                // Processing is fast and queue has data, increase batch size
                baseBatchSize = Math.min(maxBatchSize, baseBatchSize * 2);
            }

            return Math.max(minBatchSize, Math.min(maxBatchSize, baseBatchSize));
        }

        @Override
        public long calculateMaxWaitTime(QueueStats queueStats) {
            double utilization = queueStats.utilization();

            if (utilization > 0.7) {
                // High utilization - don't wait long
                return minWaitTimeMs;
            } else if (utilization > 0.3) {
                // Medium utilization - moderate wait
                return (maxWaitTimeMs + minWaitTimeMs) / 2;
            } else {
                // Low utilization - can wait longer for batching efficiency
                return maxWaitTimeMs;
            }
        }

        @Override
        public boolean shouldForceDrain(QueueStats queueStats) {
            return queueStats.utilization() > 0.8 ||
                    queueStats.currentDepth() > queueStats.capacity() * 0.9;
        }
    }

    /**
     * Simple fixed-size drain policy
     */
    class FixedDrainPolicy implements DrainPolicy {

        private final int batchSize;
        private final long maxWaitTimeMs;
        private final double forceDrainThreshold;

        public FixedDrainPolicy(int batchSize, long maxWaitTimeMs, double forceDrainThreshold) {
            this.batchSize = batchSize;
            this.maxWaitTimeMs = maxWaitTimeMs;
            this.forceDrainThreshold = forceDrainThreshold;
        }

        @Override
        public int calculateBatchSize(QueueStats queueStats, int lastBatchSize, long lastProcessingTimeMs) {
            return Math.min(batchSize, queueStats.currentDepth());
        }

        @Override
        public long calculateMaxWaitTime(QueueStats queueStats) {
            return maxWaitTimeMs;
        }

        @Override
        public boolean shouldForceDrain(QueueStats queueStats) {
            return queueStats.utilization() > forceDrainThreshold;
        }
    }
}
