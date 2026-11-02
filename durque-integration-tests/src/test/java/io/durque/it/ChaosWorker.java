package io.durque.it;

import static java.util.concurrent.TimeUnit.SECONDS;

import io.durque.SqlEffect;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.WorkerConfig;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import org.postgresql.ds.PGSimpleDataSource;

/** Runs in its own JVM so the test can kill it without running shutdown hooks. */
public final class ChaosWorker {
    private ChaosWorker() {}

    public static void main(String[] args) throws Exception {
        var parent = ProcessHandle.current().parent().orElseThrow();
        var source =
                connections(
                        System.getenv("CHAOS_URL"),
                        System.getenv("CHAOS_USER"),
                        System.getenv("CHAOS_PASSWORD"));
        var abort = new CountDownLatch(1);
        var workflow =
                copy(connection -> {
                    // Signal only after both the durable checkpoint and the uncommitted INSERT.
                    try {
                        Files.createFile(Path.of(args[0]));
                        abort.await(30, SECONDS);
                    } catch (IOException e) {
                        throw new SQLException("Cannot signal parent", e);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new SQLException(e);
                    }
                    throw new SQLException("Child was not killed in the commit window");
                });
        var worker = new Durque(source, List.of(workflow)).start(config("child"));
        try (worker) {
            try {
                parent.onExit().get(35, SECONDS);
            } finally {
                abort.countDown();
            }
        }
    }

    static WorkerConfig config(String id) {
        return new WorkerConfig(
                id, 1, 1, Duration.ofSeconds(2), Duration.ofMillis(40), Duration.ofSeconds(1));
    }

    static PGSimpleDataSource connections(String url, String user, String password) {
        var source = new PGSimpleDataSource();
        source.setURL(url);
        source.setUser(user);
        source.setPassword(password);
        source.setConnectTimeout(3);
        source.setSocketTimeout(5);
        return source;
    }

    static Workflow copy(SqlEffect beforeCommit) {
        return Workflow.builder("chaos-copy", 1)
                .step(
                        Step.named(
                                        "copy",
                                        context -> {
                                            if (context.checkpoint() == null) {
                                                context.save(
                                                        "page-1",
                                                        append(context.runId(), "page-1"));
                                            }
                                            return StepResult.complete(
                                                            "resumed after " + context.checkpoint())
                                                    .withEffect(connection -> {
                                                        append(context.runId(), "page-2")
                                                                .apply(connection);
                                                        beforeCommit.apply(connection);
                                                    });
                                        })
                                .retry(3, Duration.ZERO))
                .build();
    }

    static SqlEffect append(UUID runId, String entry) {
        return connection -> {
            try (var insert =
                    connection.prepareStatement(
                            "INSERT INTO chaos_effects (run_id, entry) VALUES (?, ?)")) {
                insert.setObject(1, runId);
                insert.setString(2, entry);
                insert.executeUpdate();
            }
        };
    }
}
