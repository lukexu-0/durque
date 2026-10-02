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

    public int limit() {
        return limit;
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
