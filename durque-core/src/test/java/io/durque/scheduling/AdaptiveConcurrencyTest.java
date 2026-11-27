package io.durque.scheduling;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;

class AdaptiveConcurrencyTest {
    private static final Duration TARGET = Duration.ofMillis(100);
    private static final Duration FAST = Duration.ofMillis(10);
    private static final Duration SLOW = Duration.ofMillis(200);

    @Test
    void sparseSuccessesProbeGraduallyAndRespectTheCeiling() {
        var controller = new AdaptiveConcurrency(1, 8, TARGET);
        assertThat(controller.limit()).isOne();
        controller.record(FAST, true);
        assertThat(controller.limit()).isOne();
        controller.record(FAST, true);
        assertThat(controller.limit()).isEqualTo(2);
        repeat(controller, 100, FAST, true);
        assertThat(controller.limit()).isEqualTo(8);
    }

    @Test
    void targetJitterAndAnIsolatedStragglerDoNotChangeTheLimit() {
        var controller = new AdaptiveConcurrency(2, 8, TARGET);
        repeat(controller, 5, FAST, true);
        assertThat(controller.limit()).isEqualTo(4);
        controller.record(Duration.ofSeconds(Long.MAX_VALUE), true);
        for (int i = 0; i < 30; i++) {
            controller.record(Duration.ofMillis(95), true);
            controller.record(Duration.ofMillis(105), true);
            assertThat(controller.limit()).isEqualTo(4);
        }
    }

    @Test
    void successfulButSlowAttemptsBackOffAndFastAttemptsRecover() {
        var controller = new AdaptiveConcurrency(2, 8, TARGET);
        repeat(controller, 100, FAST, true);
        repeat(controller, 3, SLOW, true);
        assertThat(controller.limit()).isEqualTo(4);
        repeat(controller, 30, SLOW, true);
        assertThat(controller.limit()).isEqualTo(2);
        repeat(controller, 100, FAST, true);
        assertThat(controller.limit()).isEqualTo(8);
    }

    @Test
    void elevatedErrorRateBacksOffEvenWithFastSuccessesBetweenFailures() {
        var controller = new AdaptiveConcurrency(3, 8, TARGET);
        repeat(controller, 100, FAST, true);
        controller.record(FAST, false);
        assertThat(controller.limit()).isEqualTo(8);
        controller.record(FAST, true);
        controller.record(FAST, false);
        assertThat(controller.limit()).isEqualTo(4);
        repeat(controller, 30, FAST, false);
        assertThat(controller.limit()).isEqualTo(3);
    }

    @Test
    void healthOverridesSamplesAndRestorationRequiresFreshEvidence() {
        var controller = new AdaptiveConcurrency(2, 8, TARGET);
        repeat(controller, 100, FAST, true);
        controller.healthy(false);
        assertThat(controller.limit()).isEqualTo(2);
        repeat(controller, 100, FAST, true);
        assertThat(controller.limit()).isEqualTo(2);
        controller.healthy(true);
        assertThat(controller.limit()).isEqualTo(2);
        for (int i = 0; i < 100; i++) {
            controller.healthy(true);
            controller.record(FAST, true);
        }
        assertThat(controller.limit()).isEqualTo(8);
    }

    @Test
    void onlySamplesInTheCurrentHealthyPeriodAffectAdmissions() {
        var random = new Random(0xA1D);
        for (int trial = 0; trial < 100; trial++) {
            int min = random.nextInt(1, 17);
            int max = min + random.nextInt(16);
            Duration target = Duration.ofNanos(random.nextLong(1, Long.MAX_VALUE));
            var controller = new AdaptiveConcurrency(min, max, target);
            var fresh = new AdaptiveConcurrency(min, max, target);
            boolean healthy = true;
            for (int i = 0; i < 256; i++) {
                if (random.nextInt(12) == 0) {
                    boolean next = random.nextBoolean();
                    controller.healthy(next);
                    if (healthy != next) {
                        fresh = new AdaptiveConcurrency(min, max, target);
                        healthy = next;
                    }
                } else {
                    Duration elapsed =
                            switch (random.nextInt(8)) {
                                case 0 -> Duration.ofSeconds(Long.MAX_VALUE);
                                case 1 -> target;
                                default -> Duration.ZERO;
                            };
                    boolean success = random.nextInt(10) != 0;
                    controller.record(elapsed, success);
                    if (healthy) {
                        fresh.record(elapsed, success);
                    }
                }
                assertThat(controller.limit()).isBetween(min, max).isEqualTo(fresh.limit());
            }
        }
    }

    @Test
    void simultaneousCompletionsAndHealthUpdatesStayWithinBounds() throws Exception {
        var controller = new AdaptiveConcurrency(3, 9, TARGET);
        var start = new CountDownLatch(1);
        var tasks = new ArrayList<Future<?>>();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int worker = 0; worker < 8; worker++) {
                int index = worker;
                tasks.add(
                        executor.submit(() -> {
                            start.await();
                            for (int i = 0; i < 200; i++) {
                                if (index == 0) {
                                    controller.healthy(i % 2 == 0);
                                } else {
                                    controller.record(index == 1 ? SLOW : FAST, index != 2);
                                }
                                assertThat(controller.limit()).isBetween(3, 9);
                            }
                            return null;
                        }));
            }
            start.countDown();
            for (var task : tasks) {
                task.get();
            }
        }
        // The only health writer finished unhealthy, regardless of completion order.
        assertThat(controller.limit()).isEqualTo(3);
    }

    @Test
    void fixedConcurrencyRemainsFixedAcrossAllSignals() {
        var controller = new AdaptiveConcurrency(4, 4, TARGET);
        repeat(controller, 100, Duration.ZERO, true);
        assertThat(controller.limit()).isEqualTo(4);
        repeat(controller, 100, SLOW, false);
        controller.healthy(false);
        assertThat(controller.limit()).isEqualTo(4);
    }

    @Test
    void rejectsInvalidBoundsAndDurations() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new AdaptiveConcurrency(0, 1, TARGET));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new AdaptiveConcurrency(3, 2, TARGET));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new AdaptiveConcurrency(1, 2, Duration.ZERO));
        assertThatIllegalArgumentException().isThrownBy(() -> new AdaptiveConcurrency(1, 2, null));
        for (int max : new int[] {1, 2}) {
            var controller = new AdaptiveConcurrency(1, max, TARGET);
            assertThatIllegalArgumentException()
                    .isThrownBy(() -> controller.record(Duration.ofNanos(-1), true));
            assertThatIllegalArgumentException().isThrownBy(() -> controller.record(null, true));
        }
    }

    private static void repeat(
            AdaptiveConcurrency controller, int count, Duration elapsed, boolean success) {
        for (int i = 0; i < count; i++) {
            controller.record(elapsed, success);
        }
    }
}
