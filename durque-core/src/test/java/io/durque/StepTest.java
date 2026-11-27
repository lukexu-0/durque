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

    @Test
    void retryDelayDoublesAndSaturatesWithoutWrapping() {
        Step step = configure(Step.named("send", RUN).retry(100, Duration.ofMillis(750)));
        assertThat(step.backoff(1)).isEqualTo(Duration.ofMillis(750));
        assertThat(step.backoff(2)).isEqualTo(Duration.ofMillis(1500));
        assertThat(step.backoff(3)).isEqualTo(Duration.ofSeconds(3));
        assertThat(step.backoff(17)).isEqualTo(Duration.ofSeconds(49_152));
        assertThat(step.backoff(18)).isEqualTo(Duration.ofDays(1));
        assertThat(step.backoff(65)).isEqualTo(Duration.ofDays(1));
        assertThat(step.backoff(Integer.MAX_VALUE)).isEqualTo(Duration.ofDays(1));
        assertThatIllegalArgumentException().isThrownBy(() -> step.backoff(0));
    }

    @Test
    void everyAttemptBacksOffLikeRepeatedCappedDoublingEvenBeyondTheShiftWidth() {
        long cap = Duration.ofDays(1).toMillis();
        for (long initial : new long[] {0, 1, 17, 999, cap / 2 - 1, cap / 2, cap / 2 + 1, cap}) {
            Step step = configure(Step.named("send", RUN).retry(128, Duration.ofMillis(initial)));
            long expected = initial;
            for (int attempt = 1; attempt <= step.maxAttempts(); attempt++) {
                assertThat(step.backoff(attempt))
                        .as("initial %d, attempt %d", initial, attempt)
                        .isEqualTo(Duration.ofMillis(expected));
                expected = Math.min(cap, expected * 2);
            }
        }
    }

    @Test
    void zeroBackoffRemainsImmediateAndOtherTimersRetainMillisecondPrecision() {
        Step step =
                configure(
                        Step.named("send", RUN)
                                .retry(5, Duration.ZERO)
                                .delay(Duration.ofMillis(1234))
                                .speculateAfter(Duration.ofMillis(1))
                                .bucket("sms.eu")
                                .cost(100));
        assertThat(step.maxAttempts()).isEqualTo(5);
        assertThat(step.backoff(Integer.MAX_VALUE)).isEqualTo(Duration.ZERO);
        assertThat(step.delay()).isEqualTo(Duration.ofMillis(1234));
        assertThat(step.speculateAfter()).isEqualTo(Duration.ofMillis(1));
        assertThat(step.bucket()).isEqualTo("sms.eu");
        assertThat(step.cost()).isEqualTo(100);
    }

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
