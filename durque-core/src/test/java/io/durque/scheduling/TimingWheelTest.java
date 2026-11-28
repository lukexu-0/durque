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

    @Test
    void replacesAndCancelsKeysBeforeAndAfterPromotion() {
        var wheel = new TimingWheel<String>(Duration.ofSeconds(1), START);
        Instant tie = START.plusSeconds(4100);
        wheel.schedule("first", tie);
        wheel.schedule("cancelled", tie);
        wheel.schedule("moved", tie);
        wheel.schedule("last", tie);
        wheel.schedule("moved", START.plusSeconds(1));
        assertThat(wheel.size()).isEqualTo(4);
        assertThat(wheel.cancel("cancelled")).isTrue();
        assertThat(wheel.cancel("cancelled")).isFalse();
        assertThat(wheel.advance(START.plusSeconds(4096))).containsExactly("moved");
        assertThat(wheel.cancel("moved")).isFalse();

        wheel.schedule("first", tie);
        wheel.schedule("deferred", tie.minusMillis(1));
        assertThat(wheel.advance(tie.minusMillis(2))).isEmpty();
        wheel.schedule("deferred", tie.plusSeconds(100));
        assertThat(wheel.advance(tie)).containsExactly("last", "first");
        assertThat(wheel.cancel("deferred")).isTrue();
        assertThat(wheel.advance(Instant.MAX)).isEmpty();
    }

    @Test
    void overdueInsertionsStillRespectTheObservedTimeAfterClockRollback() {
        var wheel = new TimingWheel<String>(Duration.ofMillis(1), START);
        wheel.schedule("later", START.plusSeconds(120));
        assertThat(wheel.advance(START.plusSeconds(60))).isEmpty();
        wheel.schedule("overdue", START.plusSeconds(40));
        assertThat(wheel.advance(START.plusSeconds(39))).isEmpty();
        assertThat(wheel.advance(START.plusSeconds(40))).containsExactly("overdue");
        assertThat(wheel.advance(START.plusSeconds(120))).containsExactly("later");
    }

    @Test
    void jumpsAcrossCenturiesAtNanosecondResolutionWithoutOverflow() {
        var wheel = new TimingWheel<String>(Duration.ofNanos(1), START);
        wheel.schedule("last", Instant.MAX);
        wheel.schedule("ancient", Instant.MIN);
        wheel.schedule("near", START.plusNanos(1));
        wheel.schedule("far", START.plusNanos(Long.MAX_VALUE));
        wheel.schedule("later", START.plusNanos(Long.MAX_VALUE).plusNanos(1));

        assertThat(wheel.advance(START.plusNanos(Long.MAX_VALUE)))
                .containsExactly("ancient", "near", "far");
        assertThat(wheel.advance(Instant.MAX.minusNanos(1))).containsExactly("later");
        assertThat(wheel.advance(Instant.MAX)).containsExactly("last");
    }

    @Test
    void matchesAnOrderedScanOfLiveDeadlines() {
        var wheel = new TimingWheel<Integer>(Duration.ofNanos(13), START);
        var pending = new LinkedHashMap<Integer, Instant>();
        var random = new Random(0xD047E);
        Instant now = START;
        for (int i = 0; i < 10_000; i++) {
            int key = random.nextInt(128);
            switch (random.nextInt(5)) {
                case 0, 1, 2 -> {
                    Instant deadline =
                            now.plusNanos(random.nextLong(-25, 1L << random.nextInt(1, 31)));
                    schedule(wheel, pending, key, deadline);
                }
                case 3 -> assertThat(wheel.cancel(key)).isEqualTo(pending.remove(key) != null);
                default -> {
                    now = now.plusNanos(random.nextLong(-25, 1L << random.nextInt(1, 28)));
                    checkAdvance(wheel, pending, now);
                }
            }
            assertThat(wheel.size()).isEqualTo(pending.size());
        }
        checkAdvance(wheel, pending, Instant.MAX);
    }

    @Test
    void tiedDeadlinesKeepTheirOrderAcrossCascadesCancellationAndRollback() {
        var random = new Random(0x71E);
        for (int trial = 0; trial < 100; trial++) {
            int level = random.nextInt(1, 11);
            Instant boundary = START.plusNanos(4L << (6 * level));
            if (trial % 5 == 0) {
                boundary = START.plusNanos(Long.MAX_VALUE);
            }
            var wheel = new TimingWheel<Integer>(Duration.ofNanos(4), START);
            var pending = new LinkedHashMap<Integer, Instant>();
            Instant tie = boundary.plusNanos(2);
            // Populate a distant slot, split it into exact deadlines, then roll the clock back.
            for (Instant now :
                    new Instant[] {boundary.minusNanos(1), boundary, START, tie, Instant.MAX}) {
                for (int operation = 0; operation < 128; operation++) {
                    int key = random.nextInt(64);
                    switch (random.nextInt(6)) {
                        case 0 ->
                                assertThat(wheel.cancel(key))
                                        .isEqualTo(pending.remove(key) != null);
                        case 1 ->
                                schedule(wheel, pending, key, tie.plusNanos(random.nextInt(-4, 5)));
                        case 2 ->
                                schedule(
                                        wheel,
                                        pending,
                                        key,
                                        Instant.MAX.minusNanos(random.nextInt(3)));
                        default -> schedule(wheel, pending, key, tie);
                    }
                }
                checkAdvance(wheel, pending, now);
                assertThat(wheel.size()).isEqualTo(pending.size());
            }
        }
    }

    private static void schedule(
            TimingWheel<Integer> wheel, Map<Integer, Instant> pending, int key, Instant deadline) {
        pending.remove(key);
        pending.put(key, deadline);
        wheel.schedule(key, deadline);
    }

    private static void checkAdvance(
            TimingWheel<Integer> wheel, Map<Integer, Instant> pending, Instant now) {
        var expected =
                pending.entrySet().stream()
                        .filter(entry -> !entry.getValue().isAfter(now))
                        .sorted(Map.Entry.comparingByValue())
                        .map(Map.Entry::getKey)
                        .toList();
        assertThat(wheel.advance(now)).containsExactlyElementsOf(expected);
        expected.forEach(pending::remove);
    }

    @Test
    void rejectsNonPositiveTicksAndInvalidReplacements() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new TimingWheel<>(Duration.ZERO, START));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new TimingWheel<>(Duration.ofNanos(-1), START));
        var wheel = new TimingWheel<String>(Duration.ofMillis(1), START);
        wheel.schedule("valid", START);
        assertThatIllegalArgumentException().isThrownBy(() -> wheel.schedule("valid", null));
        assertThat(wheel.advance(START)).containsExactly("valid");
    }

    @Test
    void firesInDeadlineOrderWithoutRoundingToTickBoundaries() {
        var wheel = new TimingWheel<String>(Duration.ofMillis(10), START);
        wheel.schedule("after", START.plusMillis(10).plusNanos(1));
        wheel.schedule("before", START.plusMillis(10).minusNanos(1));
        wheel.schedule("late", START.minusSeconds(2));
        wheel.schedule("now", START);
        wheel.schedule("boundary", START.plusMillis(10));

        assertThat(wheel.advance(START)).containsExactly("late", "now");
        assertThat(wheel.advance(START.plusMillis(9))).isEmpty();
        assertThat(wheel.advance(START.plusMillis(10))).containsExactly("before", "boundary");
        assertThat(wheel.advance(START.plusMillis(10))).isEmpty();
        assertThat(wheel.advance(START.plusMillis(10).plusNanos(1))).containsExactly("after");
        assertThat(wheel.size()).isZero();
    }
}
