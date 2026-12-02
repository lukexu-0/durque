package io.durque.it;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.durque.LostLeaseException;
import io.durque.SqlEffect;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

@Execution(ExecutionMode.SAME_THREAD)
class PostLockIT extends PostgresIT {
    private enum Write {
        COMPLETE,
        CHECKPOINT,
        FAIL,
        HEARTBEAT
    }

    @ParameterizedTest
    @EnumSource(Write.class)
    void expiryWhileWaitingForAnUnmodifiedAttemptRejectsTheWrite(Write write) throws Exception {
        var workflow =
                Workflow.builder("postLock", 1)
                        .step(
                                Step.named("publish", ctx -> StepResult.complete("done"))
                                        .retry(1, Duration.ZERO))
                        .build();
        var engine = new Durque(dataSource, List.of(workflow));
        var entered = new AtomicBoolean();
        SqlEffect effect = c -> entered.set(true);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor();
                var blocker = dataSource.getConnection();
                var sql = blocker.createStatement()) {
            sql.execute("TRUNCATE durque.tenants, durque.definitions CASCADE");
            var id = engine.submit(new Submission("posts", "postLock", 1, write.name(), ""));
            var lease = engine.claim("writer", Duration.ofSeconds(1)).orElseThrow();
            assertThat(lease.runId()).isEqualTo(id);
            var before = engine.find(id).orElseThrow();
            blocker.setAutoCommit(false);
            // A pure lock, not an UPDATE: PostgreSQL need not recheck the old tuple's predicates.
            try (var row =
                    sql.executeQuery(
                            "SELECT fence FROM durque.attempts WHERE status = 'ACTIVE' FOR UPDATE")) {
                assertThat(row.next()).isTrue();
                assertThat(row.getLong(1)).isEqualTo(lease.fence());
            }
            var pending =
                    executor.submit(() -> {
                        switch (write) {
                            case COMPLETE ->
                                    assertThat(
                                                    engine.complete(
                                                            lease,
                                                            StepResult.complete("stale")
                                                                    .withEffect(effect)))
                                            .isFalse();
                            case CHECKPOINT ->
                                    assertThatThrownBy(
                                                    () -> engine.checkpoint(lease, "stale", effect))
                                            .isInstanceOf(LostLeaseException.class);
                            case FAIL ->
                                    assertThat(
                                                    engine.fail(
                                                            lease,
                                                            new IllegalStateException("late")))
                                            .isFalse();
                            case HEARTBEAT ->
                                    assertThat(engine.heartbeat(lease, Duration.ofMinutes(1)))
                                            .isFalse();
                        }
                    });
            // Prove the writer was already blocked while live, and stayed blocked through expiry.
            awaitBlockedWriter(sql, false);
            awaitBlockedWriter(sql, true);
            blocker.commit();
            pending.get(5, SECONDS);
            assertThat(entered).isFalse();
            assertThat(engine.find(id)).contains(before);
            assertThat(engine.reconcile(1)).isOne();
        }
    }

    private static void awaitBlockedWriter(Statement sql, boolean expired) {
        String query =
                """
                SELECT expires_at <= clock_timestamp() FROM durque.attempts
                WHERE status = 'ACTIVE' AND EXISTS (
                    SELECT 1 FROM pg_locks
                    WHERE NOT granted AND pg_backend_pid() = ANY (pg_blocking_pids(pid)))
                """;
        await().pollInSameThread()
                .pollDelay(Duration.ZERO)
                .pollInterval(Duration.ofMillis(10))
                .atMost(5, SECONDS)
                .until(() -> {
                    try (var row = sql.executeQuery(query)) {
                        return row.next() && row.getBoolean(1) == expired;
                    }
                });
    }
}
