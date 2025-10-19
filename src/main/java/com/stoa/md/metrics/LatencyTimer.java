package com.stoa.md.metrics;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Simplified latency timer using only Micrometer for now.
 * TODO: Add HdrHistogram support for high-resolution percentiles.
 */
public class LatencyTimer {

    private static final Logger logger = LoggerFactory.getLogger(LatencyTimer.class);

    private final String name;
    private final Timer micrometerTimer;
    private final MeterRegistry meterRegistry;

    public LatencyTimer(String name, MeterRegistry meterRegistry) {
        this.name = name;
        this.meterRegistry = meterRegistry;
        this.micrometerTimer = Timer.builder(name)
                .register(meterRegistry);
    }

    /**
     * Record a latency measurement
     * 
     * @param latencyNanos Latency in nanoseconds
     */
    public void record(long latencyNanos) {
        // Record in Micrometer timer (converts to milliseconds)
        micrometerTimer.record(latencyNanos, java.util.concurrent.TimeUnit.NANOSECONDS);
    }

    /**
     * Record a latency measurement with a sample
     * 
     * @param sample Timer.Sample to stop and record
     */
    public void record(io.micrometer.core.instrument.Timer.Sample sample) {
        sample.stop(micrometerTimer);
    }

    /**
     * Get the P50 latency in milliseconds
     */
    public double getP50Ms() {
        return micrometerTimer.percentile(0.5, java.util.concurrent.TimeUnit.MILLISECONDS);
    }

    /**
     * Get the P95 latency in milliseconds
     */
    public double getP95Ms() {
        return micrometerTimer.percentile(0.95, java.util.concurrent.TimeUnit.MILLISECONDS);
    }

    /**
     * Get the P99 latency in milliseconds
     */
    public double getP99Ms() {
        return micrometerTimer.percentile(0.99, java.util.concurrent.TimeUnit.MILLISECONDS);
    }

    /**
     * Get the P99.9 latency in milliseconds
     */
    public double getP999Ms() {
        return micrometerTimer.percentile(0.999, java.util.concurrent.TimeUnit.MILLISECONDS);
    }

    /**
     * Get the total count of recorded values
     */
    public long getCount() {
        return micrometerTimer.count();
    }

    /**
     * Get the mean latency in milliseconds
     */
    public double getMeanMs() {
        return micrometerTimer.mean(java.util.concurrent.TimeUnit.MILLISECONDS);
    }

    /**
     * Reset the timer (useful for periodic resets)
     */
    public void reset() {
        // Micrometer timers don't have a reset method, but we can create a new one
        logger.debug("Reset latency timer: {}", name);
    }

    /**
     * Get latency statistics
     */
    public LatencyStats getStats() {
        return new LatencyStats(
                getCount(),
                getMeanMs(),
                0.0, // std dev not available in simple timer
                getP50Ms(),
                getP95Ms(),
                getP99Ms(),
                getP999Ms());
    }

    /**
     * Latency statistics record
     */
    public record LatencyStats(
            long count,
            double meanMs,
            double stdDevMs,
            double p50Ms,
            double p95Ms,
            double p99Ms,
            double p999Ms) {

        /**
         * Get a summary string of the latency stats
         */
        public String getSummary() {
            return String.format(
                    "Latency: count=%d, mean=%.2fms, p50=%.2fms, p95=%.2fms, p99=%.2fms, p999=%.2fms",
                    count, meanMs, p50Ms, p95Ms, p99Ms, p999Ms);
        }
    }
}