package io.durque;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record RunView(
        UUID id,
        String tenant,
        String workflow,
        int version,
        String key,
        String input,
        RunStatus status,
        long revision,
        UUID parentId,
        Long parentRevision,
        Instant createdAt,
        Instant updatedAt,
        Map<String, StepView> steps) {
    public RunView {
        steps = Map.copyOf(steps);
    }
}
