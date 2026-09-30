package io.durque;

import java.time.Instant;

/**
 * A logical attempt can have multiple physical leases. Inherited fork successes have attempt zero.
 */
public record StepView(
        String name,
        StepStatus status,
        int attempt,
        String output,
        String route,
        String checkpoint,
        String error,
        Instant dueAt) {}
