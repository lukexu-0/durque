package io.durque;

import java.time.Duration;

/** Low-cardinality lifecycle signals. Implementations must be thread safe. */
public interface WorkerObserver {
    WorkerObserver NONE = new WorkerObserver() {};

    default void starting(
            String workflow, String step, boolean speculative, boolean compensation) {}
}
