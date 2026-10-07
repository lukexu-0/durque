package io.durque;

import static io.durque.StepStatus.CANCELLED;
import static io.durque.StepStatus.COMPENSATED;
import static io.durque.StepStatus.COMPENSATING;
import static io.durque.StepStatus.COMPENSATION_FAILED;
import static io.durque.StepStatus.COMPENSATION_READY;
import static io.durque.StepStatus.FAILED;
import static io.durque.StepStatus.READY;
import static io.durque.StepStatus.RUNNING;
import static io.durque.StepStatus.SKIPPED;
import static io.durque.StepStatus.SUCCEEDED;
import static io.durque.StepStatus.WAITING;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class PlannerTest {
    private static final Action ACTION =
            context -> {
                throw new AssertionError("planning must never execute a handler");
            };

    private static Step.Builder step(String name) {
        return Step.named(name, ACTION);
    }

    private static Planner.Plan plan(Workflow workflow, RunStatus status, StepView... views) {
        return Planner.advance(
                workflow,
                status,
                Arrays.stream(views)
                        .collect(
                                Collectors.toUnmodifiableMap(StepView::name, Function.identity())));
    }

    private static StepView routed(String name, String route) {
        return new StepView(name, SUCCEEDED, 1, "output", route, null, null, null);
    }

    private static StepView state(String name, StepStatus status) {
        if (status == SUCCEEDED) {
            return routed(name, null);
        }
        int attempt =
                switch (status) {
                    case WAITING, READY, SKIPPED, COMPENSATION_READY -> 0;
                    default -> 1;
                };
        Instant due = status == READY || status == COMPENSATION_READY ? Instant.EPOCH : null;
        return new StepView(name, status, attempt, null, null, null, null, due);
    }
}
