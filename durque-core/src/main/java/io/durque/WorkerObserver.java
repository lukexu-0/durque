package io.durque;

import java.time.Duration;

/** Low-cardinality lifecycle signals. Implementations must be thread safe. */
public interface WorkerObserver {
    WorkerObserver NONE = new WorkerObserver() {};

    default void starting(
            String workflow, String step, boolean speculative, boolean compensation) {}

    default void attempt(
            String workflow,
            String step,
            boolean speculative,
            boolean compensation,
            Duration elapsed,
            String outcome) {}

    default void concurrency(int limit, int active) {}

    default void unavailable(Throwable failure) {}
}
