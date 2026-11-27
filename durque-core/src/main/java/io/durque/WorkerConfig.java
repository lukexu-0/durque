package io.durque;

import io.durque.internal.Text;
import java.time.Duration;
import java.time.temporal.ChronoUnit;

public record WorkerConfig(
        String id,
        int minConcurrency,
        int maxConcurrency,
        Duration lease,
        Duration pollInterval,
        Duration targetLatency) {
    public WorkerConfig {
        Text.identifier(id, "worker id");
        if (minConcurrency < 1 || maxConcurrency < minConcurrency) {
            throw new IllegalArgumentException("require 1 <= minConcurrency <= maxConcurrency");
        }
        if (lease.compareTo(Duration.ofMillis(90)) < 0
                || pollInterval.compareTo(Duration.ofMillis(1)) < 0
                || targetLatency.compareTo(Duration.ofMillis(1)) < 0) {
            throw new IllegalArgumentException(
                    "lease must be >=90ms; pollInterval and targetLatency >=1ms");
        }
        // Dispatch stores whole milliseconds. The watchdog must not budget a longer interval.
        lease = lease.truncatedTo(ChronoUnit.MILLIS);
    }

    public static WorkerConfig defaults(String id) {
        return new WorkerConfig(
                id, 2, 32, Duration.ofSeconds(30), Duration.ofMillis(200), Duration.ofMillis(500));
    }
}
