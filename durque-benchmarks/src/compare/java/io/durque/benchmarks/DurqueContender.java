package io.durque.benchmarks;

import com.zaxxer.hikari.HikariDataSource;
import io.durque.LocalChain;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.Worker;
import io.durque.WorkerConfig;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

final class DurqueContender implements Contender {
    private final HikariDataSource db;
    private final int steps;
    private final boolean local;
    private final Durque engine;
    private final List<Worker> workers;
    private int sequence;

    DurqueContender(HikariDataSource db, int steps, int concurrency, boolean local) {
        this.db = db;
        this.steps = steps;
        this.local = local;
        engine = new Durque(db, List.of(local ? localChain(steps) : dag(steps)));
        workers = List.of(start("left", concurrency / 2), start("right", concurrency / 2));
    }

    private static Workflow localChain(int steps) {
        var stages = new ArrayList<LocalChain.Stage>(steps);
        for (int i = 0; i < steps; i++) {
            int index = i;
            stages.add(input -> Comparison.step(input, index));
        }
        return Workflow.builder("compare", 1)
                .revision("local-" + steps)
                .step(Step.named("local", LocalChain.of(stages)))
                .build();
    }

    private static Workflow dag(int steps) {
        var workflow = Workflow.builder("compare", 1);
        for (int i = 0; i < steps; i++) {
            int index = i;
            String parent = "stage" + (i - 1);
            var stage =
                    Step.named(
                            "stage" + index,
                            ctx -> {
                                String input = index == 0 ? ctx.input() : ctx.outputs().get(parent);
                                return StepResult.complete(Comparison.step(input, index));
                            });
            workflow.step(i == 0 ? stage : stage.after(parent));
        }
        return workflow.build();
    }

    private Worker start(String id, int capacity) {
        return engine.start(
                new WorkerConfig(
                        id,
                        capacity,
                        capacity,
                        Duration.ofSeconds(30),
                        Duration.ofMillis(1),
                        Duration.ofMillis(500)));
    }

    @Override
    public String submit(String key) {
        return engine.submit(new Submission("tenant" + sequence++ % 8, "compare", 1, key, key))
                .toString();
    }

    @Override
    public String completions() {
        return """
        SELECT id, status = 'SUCCEEDED' FROM durque.runs
        WHERE id = ANY(?::uuid[]) AND status NOT IN ('RUNNING', 'COMPENSATING')
        """;
    }

    private static final String LOCAL_RESULTS =
            """
            SELECT r.request_key, r.status, count(c.revision), s.status, s.output,
                   count(d.checkpoint) FILTER (WHERE h.event = 'CHECKPOINT'
                       AND sha256(convert_to(d.checkpoint, 'UTF8')) = c.token_hash)
            FROM durque.runs r JOIN durque.steps s ON s.run_id = r.id
            LEFT JOIN durque.checkpoints c ON c.run_id = s.run_id AND c.step = s.name
            LEFT JOIN durque.history h ON h.run_id = c.run_id AND h.revision = c.revision
            LEFT JOIN durque.step_history d ON d.run_id = h.run_id AND d.name = h.step AND d.revision = h.revision
            GROUP BY r.id, s.name, s.run_id
            """;

    @Override
    public void verify(int submitted) throws SQLException {
        try (var c = db.getConnection();
                var sql = c.createStatement();
                var rows =
                        sql.executeQuery(
                                local
                                        ? LOCAL_RESULTS
                                        : """
                                        SELECT r.request_key, r.status, s.name, s.status, s.output
                                        FROM durque.runs r JOIN durque.steps s ON s.run_id = r.id
                                        """)) {
            int checked = 0;
            while (rows.next()) {
                if (local && (rows.getInt(3) != steps - 1 || rows.getInt(6) != steps - 1)) {
                    throw new IllegalStateException(
                            "Missing durable stage for " + rows.getString(1));
                }
                int index =
                        local
                                ? steps - 1
                                : Integer.parseInt(rows.getString(3).substring("stage".length()));
                if (!"SUCCEEDED".equals(rows.getString(2))
                        || !"SUCCEEDED".equals(rows.getString(4))
                        || !Comparison.expected(rows.getString(1), index + 1)
                                .equals(rows.getString(5))) {
                    throw new IllegalStateException("Invalid Durque step for " + rows.getString(1));
                }
                checked++;
            }
            if (checked != submitted * (local ? 1 : steps)) {
                throw new IllegalStateException("Unexpected Durque step count: " + checked);
            }
        }
    }

    @Override
    public void close() {
        workers.forEach(Worker::close);
    }
}
