package io.durque;

import java.sql.SQLException;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Immutable inputs for one physical execution of a logical step. */
public record StepContext(
        UUID runId,
        String tenant,
        String input,
        String step,
        int attempt,
        long fence,
        boolean compensating,
        Map<String, String> outputs,
        String checkpoint,
        Checkpointer checkpointer) {
    public StepContext {
        outputs = Map.copyOf(outputs);
        Objects.requireNonNull(checkpointer);
    }
}
