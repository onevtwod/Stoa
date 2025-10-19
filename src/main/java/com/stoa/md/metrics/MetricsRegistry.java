package com.stoa.md.metrics;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.prometheus.PrometheusConfig;
import io.micrometer.prometheus.PrometheusMeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Centralized metrics registry for the market data fan-in service.
 * Manages Micrometer registries and provides access to metrics.
 */
public class MetricsRegistry {

    private static final Logger logger = LoggerFactory.getLogger(MetricsRegistry.class);

    private final MeterRegistry meterRegistry;
    private final boolean prometheusEnabled;

    public MetricsRegistry(boolean prometheusEnabled) {
        this.prometheusEnabled = prometheusEnabled;

        if (prometheusEnabled) {
            this.meterRegistry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
            logger.info("Initialized Prometheus metrics registry");
        } else {
            this.meterRegistry = new SimpleMeterRegistry();
            logger.info("Initialized simple metrics registry");
        }
    }

    /**
     * Get the meter registry
     */
    public MeterRegistry getMeterRegistry() {
        return meterRegistry;
    }

    /**
     * Get Prometheus metrics as a string (if enabled)
     */
    public String getPrometheusMetrics() {
        if (prometheusEnabled && meterRegistry instanceof PrometheusMeterRegistry prometheusRegistry) {
            return prometheusRegistry.scrape();
        }
        return "";
    }

    /**
     * Check if Prometheus is enabled
     */
    public boolean isPrometheusEnabled() {
        return prometheusEnabled;
    }

    /**
     * Close the metrics registry
     */
    public void close() {
        meterRegistry.close();
        logger.info("Closed metrics registry");
    }
}
