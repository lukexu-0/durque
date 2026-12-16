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

    QueueTelemetry(Durque engine, MeterRegistry meters) {
        this.engine = engine;
        clock = meters == null ? Clock.SYSTEM : meters.config().clock();
        if (meters != null) {
            refreshAt = clock.monotonicTime();
            gauge("durque.queue.due", QueueSnapshot::due).register(meters);
            gauge("durque.queue.delayed", QueueSnapshot::delayed).register(meters);
            gauge("durque.queue.active", QueueSnapshot::active).register(meters);
            gauge("durque.queue.expired", QueueSnapshot::expired).register(meters);
            gauge("durque.queue.oldest", QueueTelemetry::oldestSeconds)
                    .baseUnit("seconds")
                    .register(meters);
        }
    }

    private static double oldestSeconds(QueueSnapshot sample) {
        var age = sample.oldestDueAge();
        return age.getSeconds() + age.getNano() / 1_000_000_000.0;
    }

    private Gauge.Builder<QueueTelemetry> gauge(
            String name, ToDoubleFunction<QueueSnapshot> field) {
        return Gauge.builder(name, this, telemetry -> telemetry.value(field));
    }

    private synchronized double value(ToDoubleFunction<QueueSnapshot> field) {
        if (clock.monotonicTime() - refreshAt >= 0) {
            try {
                snapshot = engine.queueSnapshot();
            } catch (DurqueException unavailable) {
                snapshot = null;
            }
            // Start the interval after checkout and query, even for a slow failed connection.
            refreshAt = clock.monotonicTime() + (snapshot == null ? RETRY_NANOS : SAMPLE_NANOS);
        }
        return snapshot == null ? Double.NaN : field.applyAsDouble(snapshot);
    }
}
