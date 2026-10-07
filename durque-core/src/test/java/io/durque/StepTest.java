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
}
