package io.durque.benchmarks;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.WorkerConfig;
import io.durque.WorkerObserver;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/** Continuous service or an idle worker between requests. No observer polls the database. */
public final class EngineBenchmark implements WorkerObserver {
    private final int window;
    private final Semaphore slots;

    private EngineBenchmark(boolean idle) {
        window = idle ? 1 : 16;
        slots = new Semaphore(window);
    }

    @Override
    public void attempt(
            String workflow,
            String step,
            boolean speculative,
            boolean compensating,
            Duration elapsed,
            String outcome) {
        slots.release();
    }

    private void acquire(int count) throws InterruptedException {
        if (!slots.tryAcquire(count, 10, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Workers did not drain the measurement window");
        }
    }
}
