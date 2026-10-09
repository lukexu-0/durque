package io.durque.scheduling;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

class TimingWheelTest {
    private static final Instant START = Instant.parse("2025-01-01T00:00:00.987654321Z");

    @Test
    void wrapsAndCascadesWithoutDroppingFutureRevolutions() {
        var wheel = new TimingWheel<Integer>(Duration.ofMillis(1), START);
        for (int delay : new int[] {4097, 65, 4096, 63, 262145, 64, 4095, 262144}) {
            wheel.schedule(delay, START.plusMillis(delay));
        }

        assertThat(wheel.advance(START.plusMillis(63))).containsExactly(63);
        assertThat(wheel.advance(START.plusMillis(64))).containsExactly(64);
        wheel.schedule(128, START.plusMillis(128));
        assertThat(wheel.advance(START.plusMillis(4095))).containsExactly(65, 128, 4095);
        assertThat(wheel.advance(START.plusMillis(4096))).containsExactly(4096);
        assertThat(wheel.advance(START.plusMillis(262144))).containsExactly(4097, 262144);
        assertThat(wheel.advance(START.plusMillis(262145))).containsExactly(262145);
        assertThat(wheel.size()).isZero();
    }
}
