package io.durque.spring;

import io.durque.DurqueException;
import io.durque.postgres.Durque;
import io.durque.postgres.QueueSnapshot;
import io.micrometer.core.instrument.Clock;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.function.ToDoubleFunction;

/** One demand-driven database sample shared by every queue gauge, independent of local workers. */
final class QueueTelemetry {
    private static final long SAMPLE_NANOS = Duration.ofSeconds(1).toNanos();
    private static final long RETRY_NANOS = Duration.ofSeconds(5).toNanos();

    private final Durque engine;
    private final Clock clock;
    private long refreshAt;
    private QueueSnapshot snapshot;

    private static double oldestSeconds(QueueSnapshot sample) {
        var age = sample.oldestDueAge();
        return age.getSeconds() + age.getNano() / 1_000_000_000.0;
    }
}
