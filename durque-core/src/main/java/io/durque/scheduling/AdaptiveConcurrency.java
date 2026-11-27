package io.durque.scheduling;

import java.time.Duration;

/**
 * Per-worker additive increase, multiplicative decrease controller. The limit applies to new
 * admissions; reducing it does not cancel attempts already running.
 */
public final class AdaptiveConcurrency {
    private static final double SAMPLE_WEIGHT = 0.2;
    private final int min;
    private final int max;
    private final double fastSeconds;
    private final double slowSeconds;

    private volatile int limit;
    private boolean healthy = true;
    private double errorRate;
    private double slowRate;
    private int headroom;

    public AdaptiveConcurrency(int min, int max, Duration targetLatency) {
        if (min < 1 || max < min) {
            throw new IllegalArgumentException("Require 1 <= min <= max");
        }
        if (targetLatency == null || !targetLatency.isPositive()) {
            throw new IllegalArgumentException("Target latency must be positive");
        }
        this.min = min;
        this.max = max;
        this.limit = min;
        double target = seconds(targetLatency);
        fastSeconds = target * 0.9;
        slowSeconds = target * 1.1;
    }

    public int limit() {
        return limit;
    }

    /** Record one completed attempt, including failed attempts. */
    public void record(Duration elapsed, boolean success) {
        if (elapsed == null || elapsed.isNegative()) {
            throw new IllegalArgumentException("Elapsed time must be non-negative");
        }
        if (min != max) {
            sample(elapsed, success);
        }
    }

    private synchronized void sample(Duration elapsed, boolean success) {
        if (!healthy) {
            return;
        }

        // Smooth the fraction of slow attempts, not their duration: a single outlier has
        // bounded influence. Completion-based sampling also works for sparse traffic.
        double latency = seconds(elapsed);
        errorRate += SAMPLE_WEIGHT * ((success ? 0 : 1) - errorRate);
        slowRate += SAMPLE_WEIGHT * ((latency > slowSeconds ? 1 : 0) - slowRate);
        if (errorRate > 0.25 || slowRate > 0.40) {
            limit = Math.max(min, limit / 2);
            resetSignals();
        } else if (errorRate < 0.05 && slowRate < 0.10 && latency < fastSeconds && limit < max) {
            // Probe after roughly one batch of fast completions, bounded at both extremes.
            if (++headroom >= Math.clamp(limit, 2, 8)) {
                limit++;
                headroom = 0;
            }
        } else {
            headroom = 0;
        }
    }

    /** An unhealthy downstream permits only the configured minimum. Recovery starts there. */
    public synchronized void healthy(boolean healthy) {
        if (this.healthy != healthy) {
            this.healthy = healthy;
            limit = min;
            resetSignals();
        }
    }

    private void resetSignals() {
        errorRate = 0;
        slowRate = 0;
        headroom = 0;
    }

    private static double seconds(Duration duration) {
        return duration.getSeconds() + duration.getNano() * 1e-9;
    }
}
