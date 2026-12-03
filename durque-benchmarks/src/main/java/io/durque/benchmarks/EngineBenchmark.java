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

    private double run(Durque engine, String phase, int count) throws InterruptedException {
        long start = System.nanoTime();
        for (int i = 0; i < count; i++) {
            acquire(1);
            if (window == 1) {
                // Give the worker an empty queue between arrivals. The gap is outside the
                // measured PostgreSQL run lifetime but included in wall-clock arrival rate.
                Thread.sleep(25);
            }
            engine.submit(new Submission("tenant" + i % 8, "measure", 1, phase + i, phase));
        }
        acquire(window);
        slots.release(window);
        return (System.nanoTime() - start) / 1e9;
    }

    private void acquire(int count) throws InterruptedException {
        if (!slots.tryAcquire(count, 10, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Workers did not drain the measurement window");
        }
    }

    private static void report(HikariDataSource db, int samples, double seconds)
            throws SQLException {
        try (var connection = db.getConnection();
                var query = connection.createStatement();
                var rows =
                        query.executeQuery(
                                """
                                SELECT count(*), percentile_cont(0.5) WITHIN GROUP (ORDER BY ms),
                                       percentile_cont(0.99) WITHIN GROUP (ORDER BY ms)
                                FROM (SELECT extract(epoch FROM updated_at - created_at) * 1000 AS ms
                                      FROM durque.runs WHERE input = 'sample' AND status = 'SUCCEEDED') r
                                """)) {
            rows.next();
            if (rows.getInt(1) != samples) {
                throw new IllegalStateException("Not every measured run committed successfully");
            }
            System.out.printf(
                    Locale.ROOT,
                    "runs=%d runs/s=%.1f p50_ms=%.3f p99_ms=%.3f%n",
                    samples,
                    samples / seconds,
                    rows.getDouble(2),
                    rows.getDouble(3));
        }
    }
}
