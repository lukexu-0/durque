package io.durque.spring;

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
}
