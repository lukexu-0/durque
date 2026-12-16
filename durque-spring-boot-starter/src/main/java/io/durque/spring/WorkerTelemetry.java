package io.durque.spring;

import io.durque.Worker;
import io.durque.WorkerObserver;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import java.time.Duration;

final class WorkerTelemetry implements WorkerObserver {
    private final MeterRegistry meters;
    private final Counter unavailable;
    private final ObservationRegistry observations;
    // The paired callbacks execute on the same attempt thread, including on failure.
    private final ThreadLocal<Observation.Scope> scopes = new ThreadLocal<>();

    WorkerTelemetry(MeterRegistry meters, ObservationRegistry observations) {
        this.meters = meters;
        this.unavailable = meters == null ? null : meters.counter("durque.unavailable");
        this.observations = observations;
    }

    void bind(Worker worker) {
        if (meters != null) {
            meters.gauge("durque.worker.limit", worker, Worker::limit);
            meters.gauge("durque.worker.active", worker, Worker::active);
        }
    }

    @Override
    public void starting(String workflow, String step, boolean speculative, boolean compensation) {
        if (observations != ObservationRegistry.NOOP) {
            var observation =
                    Observation.createNotStarted("durque.attempt", observations)
                            .lowCardinalityKeyValue("workflow", workflow)
                            .lowCardinalityKeyValue("step", step)
                            .lowCardinalityKeyValue("speculative", Boolean.toString(speculative))
                            .lowCardinalityKeyValue("compensation", Boolean.toString(compensation));
            scopes.set(observation.start().openScope());
        }
    }

    @Override
    public void attempt(
            String workflow,
            String step,
            boolean speculative,
            boolean compensation,
            Duration elapsed,
            String outcome) {
        if (observations != ObservationRegistry.NOOP) {
            var scope = scopes.get();
            scopes.remove();
            if (scope != null) {
                var observation = scope.getCurrentObservation();
                try (scope) {
                    observation.lowCardinalityKeyValue("outcome", outcome);
                } finally {
                    observation.stop();
                }
            }
        }
        if (meters != null) {
            meters.timer(
                            "durque.attempts",
                            "workflow",
                            workflow,
                            "step",
                            step,
                            "outcome",
                            outcome,
                            "speculative",
                            Boolean.toString(speculative),
                            "compensation",
                            Boolean.toString(compensation))
                    .record(elapsed);
        }
    }

    @Override
    public void unavailable(Throwable failure) {
        if (unavailable != null) {
            unavailable.increment();
        }
    }
}
