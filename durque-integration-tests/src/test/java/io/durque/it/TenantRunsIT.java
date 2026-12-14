package io.durque.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import io.durque.HistoryEntry;
import io.durque.IdempotencyConflictException;
import io.durque.SqlEffect;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.postgres.TenantRuns;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TenantRunsIT extends PostgresIT {
    private static final UUID MISSING = new UUID(0, 0);
    private Durque engine;

    @BeforeAll
    void open() {
        var step = Step.named("echo", ctx -> StepResult.complete(ctx.input()));
        engine = new Durque(dataSource, List.of(Workflow.builder("copy", 1).step(step).build()));
    }

    @BeforeEach
    void reset() {
        jdbc.execute("TRUNCATE durque.tenants, durque.definitions CASCADE");
    }

    private UUID submit(String tenant) {
        return engine.submit(new Submission(tenant, "copy", 1, "shared", "private:" + tenant));
    }

    private static void hidden(TenantRuns scope, UUID id, Throwable missing) {
        assertThat(scope.find(id)).isEmpty();
        unknown(() -> scope.at(id, 1), missing);
        unknown(() -> scope.history(id, 0, 1), missing);
        unknown(() -> scope.history(id, 1, 1), missing);
        // An existing request key must not reveal either a replay or a conflict.
        unknown(() -> scope.fork(id, 1, "branch"), missing);
    }

    private static void unknown(Runnable request, Throwable missing) {
        assertThatThrownBy(request::run)
                .isExactlyInstanceOf(NoSuchElementException.class)
                .hasMessage(missing.getMessage());
    }
}
