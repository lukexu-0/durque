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

    public static void main(String[] args) throws Exception {
        boolean idle = args.length > 0 && "idle".equals(args[0]);
        int index = idle ? 1 : 0;
        int samples = args.length == index ? (idle ? 20 : 500) : Integer.parseInt(args[index]);
        if (samples < 1 || args.length > index + 1) {
            throw new IllegalArgumentException("Expected [idle] [positive number of runs]");
        }
        var config = new HikariConfig();
        config.setJdbcUrl(System.getenv("DURQUE_TEST_URL"));
        config.setUsername(System.getenv("DURQUE_TEST_USER"));
        config.setPassword(System.getenv("DURQUE_TEST_PASSWORD"));
        config.setMaximumPoolSize(20);
        var workflow =
                Workflow.builder("measure", 1)
                        .step(Step.named("echo", context -> StepResult.complete(context.input())))
                        .build();
        try (var db = new HikariDataSource(config)) {
            var engine = new Durque(db, List.of(workflow));
            var benchmark = new EngineBenchmark(idle);
            try (var _ = engine.start(WorkerConfig.defaults("left"), benchmark);
                    var _ = idle ? null : engine.start(WorkerConfig.defaults("right"), benchmark)) {
                benchmark.run(engine, "warm", idle ? 10 : 200);
                double seconds = benchmark.run(engine, "sample", samples);
                report(db, samples, seconds);
            }
        }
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
