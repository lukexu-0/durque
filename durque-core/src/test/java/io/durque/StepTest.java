package io.durque;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.time.Duration;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class StepTest {
    private static final Action RUN = context -> StepResult.complete("ok");

    @ParameterizedTest
    @MethodSource("invalidTimers")
    void rejectsLossyOrOutOfRangeTimers(Duration invalid) {
        var step = Step.named("send", RUN);
        assertThatIllegalArgumentException().isThrownBy(() -> step.retry(1, invalid));
        assertThatIllegalArgumentException().isThrownBy(() -> step.delay(invalid));
        assertThatIllegalArgumentException().isThrownBy(() -> step.speculateAfter(invalid));
    }

    static Stream<Duration> invalidTimers() {
        return Stream.of(
                null,
                Duration.ofMillis(-1),
                Duration.ofNanos(1_000_001),
                Duration.ofSeconds(Long.MAX_VALUE));
    }

    @Test
    void rejectsInvalidExecutionPoliciesAndAmbiguousConditions() {
        var step = Step.named("send", RUN);
        assertThatIllegalArgumentException().isThrownBy(() -> Step.named("send", null));
        assertThatIllegalArgumentException().isThrownBy(() -> step.compensate(null));
        assertThatIllegalArgumentException().isThrownBy(() -> step.retry(0, Duration.ZERO));
        assertThatIllegalArgumentException().isThrownBy(() -> step.retry(1, Duration.ofDays(2)));
        assertThatIllegalArgumentException().isThrownBy(() -> step.speculateAfter(Duration.ZERO));
        assertThatIllegalArgumentException().isThrownBy(() -> step.cost(0));
        assertThatIllegalArgumentException().isThrownBy(() -> step.cost(101));
        assertThatIllegalArgumentException().isThrownBy(() -> step.when("choose", "  "));
        assertThatIllegalArgumentException().isThrownBy(() -> step.when("choose", "x\0y"));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> step.when("choose", "yes").when("choose", "no"));
    }

    private static Step configure(Step.Builder step) {
        return Workflow.builder("message", 1).step(step).build().step("send");
    }
}
