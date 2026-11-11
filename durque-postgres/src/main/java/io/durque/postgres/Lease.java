package io.durque.postgres;

import java.time.Instant;
import java.util.UUID;

/** A physical delivery, not a permission to write without revalidating against PostgreSQL. */
public record Lease(
        UUID runId,
        String workflow,
        int version,
        String step,
        int attempt,
        long fence,
        String worker,
        boolean speculative,
        boolean compensating,
        Instant expiresAt,
        String traceParent) {}
