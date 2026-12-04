package io.durque.benchmarks;

import io.durque.scheduling.TimingWheel;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/** Time whole timer cohorts, not key construction, scheduling, or clock reads. */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
public class TimerBenchmark {
    private static final Duration TICK = Duration.ofMillis(10);
    private static final Instant BOUNDARY = Instant.EPOCH.plusSeconds(60);
    private static final Instant END = BOUNDARY.plus(TICK);

    @State(Scope.Thread)
    public static class Cohort {
        @Param({"128", "4096"})
        public int timers;

        @Param({"true", "false"})
        public boolean tied;

        Integer[] keys;
        private Instant[] deadlines;
        TimingWheel<Integer> wheel;

        @Setup
        public void prepare() {
            keys = new Integer[timers];
            deadlines = new Instant[timers];
            for (int i = 0; i < timers; i++) {
                keys[i] = i;
                deadlines[i] = BOUNDARY.plusNanos(tied ? 1 : i + 1);
            }
        }

        @Setup(Level.Invocation)
        public void schedule() {
            wheel = new TimingWheel<>(TICK, Instant.EPOCH);
            for (int i = 0; i < timers; i++) {
                wheel.schedule(keys[i], deadlines[i]);
            }
        }
    }

    @State(Scope.Thread)
    public static class Promoted extends Cohort {
        @Setup(Level.Invocation)
        public void promote() {
            wheel.advance(BOUNDARY);
        }
    }

    @Benchmark
    public List<Integer> expire(Cohort cohort) {
        return cohort.wheel.advance(END);
    }

    @Benchmark
    public int cancel(Promoted cohort) {
        int removed = 0;
        for (Integer key : cohort.keys) {
            if (cohort.wheel.cancel(key)) {
                removed++;
            }
        }
        return removed;
    }

    @State(Scope.Thread)
    public static class Sparse {
        static final int JUMPS = 1024;
        private final Instant[] times = new Instant[JUMPS];
        private TimingWheel<Integer> wheel;

        @Setup
        public void prepare() {
            for (int i = 0; i < JUMPS; i++) {
                times[i] = Instant.EPOCH.plusSeconds(3600L * (i + 1));
            }
        }

        @Setup(Level.Invocation)
        public void schedule() {
            wheel = new TimingWheel<>(TICK, Instant.EPOCH);
            wheel.schedule(1, Instant.MAX);
        }
    }

    @Benchmark
    @OperationsPerInvocation(Sparse.JUMPS)
    @OutputTimeUnit(TimeUnit.NANOSECONDS)
    public int sparseJump(Sparse sparse) {
        int fired = 0;
        for (Instant now : sparse.times) {
            fired += sparse.wheel.advance(now).size();
        }
        return fired;
    }
}
