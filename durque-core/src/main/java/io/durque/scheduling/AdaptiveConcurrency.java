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

    private void resetSignals() {
        errorRate = 0;
        slowRate = 0;
        headroom = 0;
    }
}
