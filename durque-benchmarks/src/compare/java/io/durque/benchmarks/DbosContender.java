package io.durque.benchmarks;

import com.zaxxer.hikari.HikariDataSource;
import dev.dbos.transact.DBOS;
import dev.dbos.transact.DBOSClient;
import dev.dbos.transact.StartWorkflowOptions;
import dev.dbos.transact.config.DBOSConfig;
import dev.dbos.transact.json.SerializationUtil;
import dev.dbos.transact.migrations.MigrationManager;
import dev.dbos.transact.workflow.QueueOptions;
import dev.dbos.transact.workflow.StepOptions;
import dev.dbos.transact.workflow.Workflow;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Objects;

final class DbosContender implements Contender {
    private static final String QUEUE = "comparison";

    private final HikariDataSource db;
    private final int steps;
    private final DBOS dbos;
    private final Chain chain;
    private final StartWorkflowOptions options;

    DbosContender(HikariDataSource db, int steps, int concurrency, boolean queued)
            throws Exception {
        if (Boolean.parseBoolean(System.getenv("DBOS__CLOUD"))) {
            throw new IllegalStateException("DBOS Cloud forces the admin server on; run locally");
        }
        this.db = db;
        this.steps = steps;
        var config = DBOSConfig.defaults("durque-benchmark").withDataSource(db);
        MigrationManager.runMigrations(config);
        if (queued) {
            // Register before launch so the first discovery pass sees the queue, not the next
            // one a second later. Both the client and the executor borrow the driver's pool.
            try (var client = new DBOSClient(db, null, null, config.appName())) {
                client.registerQueue(
                        QUEUE,
                        new QueueOptions()
                                .withWorkerConcurrency(concurrency)
                                .withPollingInterval(Duration.ofMillis(1)));
            }
        }
        options = new StartWorkflowOptions().withQueue(queued ? QUEUE : null);
        dbos = new DBOS(config.withMigrate(false));
        var checkpoints = new StepOptions[steps];
        for (int i = 0; i < steps; i++) {
            checkpoints[i] = new StepOptions("step-" + i);
        }
        chain = dbos.registerProxy(Chain.class, new Workload(dbos, checkpoints));
        dbos.launch();
    }

    private interface Chain {
        String run(String key);
    }

    private record Workload(DBOS dbos, StepOptions[] checkpoints) implements Chain {
        @Override
        @Workflow
        public String run(String key) {
            String value = key;
            for (int i = 0; i < checkpoints.length; i++) {
                int index = i;
                String input = value;
                value = dbos.runStep(() -> Comparison.step(input, index), checkpoints[i]);
            }
            return value;
        }
    }

    @Override
    public String submit(String key) {
        return dbos.startWorkflow(() -> chain.run(key), options.withWorkflowId(key)).workflowId();
    }

    @Override
    public String completions() {
        return """
        SELECT workflow_uuid, status = 'SUCCESS'
        FROM dbos.workflow_status
        WHERE workflow_uuid = ANY (?)
          AND status IN ('SUCCESS', 'ERROR', 'CANCELLED', 'MAX_RECOVERY_ATTEMPTS_EXCEEDED')
        """;
    }

    @Override
    public void verify(int submitted) throws SQLException {
        String sql =
                """
                SELECT w.workflow_uuid, w.status, w.queue_name, w.serialization, r.output,
                       count(p.function_id) AS checkpoints,
                       count(p.output) FILTER (WHERE p.error IS NULL) AS succeeded
                FROM dbos.workflow_status w
                LEFT JOIN dbos.workflow_output r USING (workflow_uuid)
                LEFT JOIN dbos.operation_outputs p USING (workflow_uuid)
                GROUP BY w.workflow_uuid, r.output
                """;
        try (var connection = db.getConnection();
                var query = connection.createStatement();
                var rows = query.executeQuery(sql)) {
            int verified = 0;
            while (rows.next()) {
                String key = rows.getString("workflow_uuid");
                var output =
                        SerializationUtil.deserializeValue(
                                rows.getString("output"), rows.getString("serialization"), null);
                if (!"SUCCESS".equals(rows.getString("status"))
                        || !Objects.equals(options.queueName(), rows.getString("queue_name"))
                        || rows.getInt("checkpoints") != steps
                        || rows.getInt("succeeded") != steps
                        || !Comparison.expected(key, steps).equals(output)) {
                    throw new IllegalStateException("Invalid DBOS workflow or checkpoints: " + key);
                }
                verified++;
            }
            if (verified != submitted) {
                throw new IllegalStateException(
                        "Expected " + submitted + " DBOS workflows, found " + verified);
            }
        }
    }

    @Override
    public void close() {
        dbos.close();
    }
}
