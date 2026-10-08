package io.durque;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

class WorkflowTest {
    private static final Action RUN = context -> StepResult.complete("ok");

    @Test
    void rejectsEmptyDuplicateMissingAndCyclicDefinitions() {
        assertThatIllegalArgumentException().isThrownBy(() -> Workflow.builder("test", 1).build());
        assertThatIllegalArgumentException()
                .isThrownBy(() ->
                        Workflow.builder("test", 1)
                                .step(Step.named("a", RUN))
                                .step(Step.named("a", RUN))
                                .build());
        assertThatIllegalArgumentException()
                .isThrownBy(() ->
                        Workflow.builder("test", 1)
                                .step(Step.named("a", RUN).when("missing", "yes"))
                                .build());
        assertThatIllegalArgumentException()
                .isThrownBy(() ->
                        Workflow.builder("test", 1).step(Step.named("a", RUN).after("a")).build());
        assertThatIllegalArgumentException()
                .isThrownBy(() ->
                        Workflow.builder("test", 1)
                                .step(Step.named("independent", RUN))
                                .step(Step.named("a", RUN).after("b"))
                                .step(Step.named("b", RUN).when("c", "go"))
                                .step(Step.named("c", RUN).after("a"))
                                .build());
    }
}
