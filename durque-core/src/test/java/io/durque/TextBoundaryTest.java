package io.durque;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class TextBoundaryTest {
    @Test
    void ambiguousDatabaseKeysAndUnrepresentableResultsAreRejectedBeforeEncoding() {
        for (String bad : new String[] {"left\uD800", "\uDC00right", "a\0b"}) {
            assertThatThrownBy(() -> new Submission("tenant", "flow", 1, bad, "input"))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> StepResult.complete(bad))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> StepResult.routed(bad, "ok"))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() ->
                            Step.named("next", c -> StepResult.complete("ok")).when("before", bad))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        var request = new Submission("tenant", "flow", 0, "a\uD834\uDD1Eb", "");
        assertThat(request.key().codePointAt(1)).isEqualTo(0x1D11E);
    }
}
