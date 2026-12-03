package io.durque.benchmarks;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.durque.RunView;
import io.durque.SqlEffect;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.StepStatus;
import io.durque.Submission;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.function.Supplier;

/** Single-reader latency for one active step with a deep checkpoint history on fresh PostgreSQL. */
public final class HistoryBenchmark {
    public static void main(String[] args) throws SQLException {
        int revisions = args.length == 0 ? 50_000 : Integer.parseInt(args[0]);
        if (args.length > 1 || revisions < 4) {
            throw new IllegalArgumentException("Expected a revision count of at least 4");
        }
        var config = new HikariConfig();
        config.setJdbcUrl(System.getenv("DURQUE_TEST_URL"));
        config.setUsername(System.getenv("DURQUE_TEST_USER"));
        config.setPassword(System.getenv("DURQUE_TEST_PASSWORD"));
        config.setMaximumPoolSize(2);
        var workflow =
                Workflow.builder("history", 1)
                        .step(Step.named("scan", context -> StepResult.complete(context.input())))
                        .build();
        try (var db = new HikariDataSource(config)) {
            var engine = new Durque(db, List.of(workflow));
            var id = engine.submit(new Submission("tenant", "history", 1, "scan", "input"));
            var lease = engine.claim("reader", Duration.ofMinutes(5)).orElseThrow();
            engine.checkpoint(lease, "3", SqlEffect.NONE);
            populate(db, id, revisions);

            var first = engine.at(id, 1);
            var step = first.steps().get("scan");
            if (first.revision() != 1
                    || step.status() != StepStatus.READY
                    || step.checkpoint() != null) {
                throw new IllegalStateException("Incorrect submission snapshot");
            }
            check(engine.at(id, 3), 3);
            check(engine.at(id, revisions), revisions);
            measure("find", revisions, () -> engine.find(id).orElseThrow());
            measure("at", revisions - 1, () -> engine.at(id, revisions - 1));
        }
    }

    // Append the remaining checkpoints and publish the matching live state in one committed
    // statement.
    private static void populate(HikariDataSource db, UUID id, int revisions) throws SQLException {
        try (var connection = db.getConnection();
                var insert =
                        connection.prepareStatement(
                                """
                                WITH headers AS (
                                    INSERT INTO durque.history (run_id, revision, at, status, event, step)
                                    SELECT ?, n, clock_timestamp(), 'RUNNING', 'CHECKPOINT', 'scan'
                                    FROM generate_series(4, ?) n RETURNING run_id, revision, at, step
                                ), deltas AS (
                                    INSERT INTO durque.step_history (run_id, name, revision, status, attempt, checkpoint)
                                    SELECT run_id, step, revision, 'RUNNING', 1, revision::text FROM headers
                                    RETURNING run_id, name, revision, checkpoint
                                ), receipts AS (
                                    INSERT INTO durque.checkpoints (run_id, step, compensating, token_hash, revision)
                                    SELECT run_id, name, false, sha256(convert_to(checkpoint, 'UTF8')), revision FROM deltas
                                ), latest AS (
                                    UPDATE durque.runs r SET revision = h.revision, updated_at = h.at
                                    FROM headers h WHERE r.id = h.run_id AND h.revision = ? RETURNING r.id, r.revision
                                )
                                UPDATE durque.steps s SET checkpoint = l.revision::text FROM latest l WHERE s.run_id = l.id
                                """);
                var stats = connection.createStatement()) {
            insert.setObject(1, id);
            insert.setInt(2, revisions);
            insert.setInt(3, revisions);
            insert.executeUpdate();
            stats.execute("ANALYZE durque.runs, durque.steps, durque.history, durque.step_history");
        }
    }

    private static void check(RunView view, int revision) {
        if (view.revision() != revision
                || !Integer.toString(revision).equals(view.steps().get("scan").checkpoint())) {
            throw new IllegalStateException("Incorrect checkpoint at revision " + revision);
        }
    }

    private static void measure(String operation, int revision, Supplier<RunView> read) {
        for (int i = 0; i < 10; i++) {
            check(read.get(), revision);
        }
        var nanos = new long[20];
        for (int i = 0; i < nanos.length; i++) {
            long start = System.nanoTime();
            var result = read.get();
            nanos[i] = System.nanoTime() - start;
            check(result, revision);
        }
        Arrays.sort(nanos);
        // Nearest ranks: p99 is the maximum of these 20 observations.
        System.out.printf(
                Locale.ROOT,
                "op=%s revision=%d samples=%d p50_us=%.3f p99_us=%.3f%n",
                operation,
                revision,
                nanos.length,
                nanos[9] / 1e3,
                nanos[19] / 1e3);
    }
}
