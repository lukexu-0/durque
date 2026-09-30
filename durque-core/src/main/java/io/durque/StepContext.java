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

    /**
     * Stable across retries, worker replacements and hedges. Use with external idempotent services.
     */
    public String idempotencyKey() {
        return runId + ":" + step + (compensating ? ":undo" : ":do");
    }

    /** Each distinct progress token commits its write once; use monotonically advancing tokens. */
    public void save(String progress, SqlEffect effect) throws SQLException {
        checkpointer.save(Objects.requireNonNull(progress), Objects.requireNonNull(effect));
    }

    public void save(String progress) throws SQLException {
        save(progress, SqlEffect.NONE);
    }
}
