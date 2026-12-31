package io.durque.benchmarks;

import com.zaxxer.hikari.HikariDataSource;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.Worker;
import io.durque.WorkerConfig;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;

final class DurqueContender implements Contender {
    private final HikariDataSource db;
    private final int steps;
    private final Durque engine;
    private final List<Worker> workers;
    private int sequence;

    DurqueContender(HikariDataSource db, int steps, int concurrency) {
        this.db = db;
        this.steps = steps;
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
        engine = new Durque(db, List.of(workflow.build()));
        workers = List.of(start("left", concurrency / 2), start("right", concurrency / 2));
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

    @Override
    public void verify(int submitted) throws SQLException {
        try (var c = db.getConnection();
                var sql = c.createStatement();
                var rows =
                        sql.executeQuery(
                                """
                                SELECT r.request_key, r.status, s.name, s.status, s.output
                                FROM durque.runs r JOIN durque.steps s ON s.run_id = r.id
                                """)) {
            int checked = 0;
            while (rows.next()) {
                int index = Integer.parseInt(rows.getString(3).substring("stage".length()));
                if (!"SUCCEEDED".equals(rows.getString(2))
                        || !"SUCCEEDED".equals(rows.getString(4))
                        || !Comparison.expected(rows.getString(1), index + 1)
                                .equals(rows.getString(5))) {
                    throw new IllegalStateException("Invalid Durque step for " + rows.getString(1));
                }
                checked++;
            }
            if (checked != submitted * steps) {
                throw new IllegalStateException("Unexpected Durque step count: " + checked);
            }
        }
    }

    @Override
    public void close() {
        workers.forEach(Worker::close);
    }
}
