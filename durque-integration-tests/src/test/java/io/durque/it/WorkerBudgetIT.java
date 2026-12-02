package io.durque.it;

import static io.durque.it.WorkerIT.expect;
import static io.durque.it.WorkerIT.single;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariDataSource;
import io.durque.RunStatus;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.it.WorkerIT.Gate;
import io.durque.it.WorkerIT.Job;
import io.durque.postgres.Durque;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.jdbc.core.JdbcTemplate;

@Execution(ExecutionMode.SAME_THREAD)
class WorkerBudgetIT extends PostgresIT {
    @Test
    void waitingForAConnectionDoesNotConsumeTheFirstLease() throws Exception {
        var calls = new AtomicInteger();
        var send =
                Step.named(
                                "send",
                                ctx -> {
                                    calls.incrementAndGet();
                                    return StepResult.complete("sent");
                                })
                        .retry(1, Duration.ZERO);
        var job = new Job(dataSource, "delivery", send);
        var config = single("sender", 1000, 50);
        var pool = dataSource.unwrap(HikariDataSource.class);
        var max = pool.getMaximumPoolSize();
        pool.setMaximumPoolSize(1);
        var stats = pool.getHikariPoolMXBean();
        stats.softEvictConnections();
        try {
            var held = pool.getConnection();
            var worker = job.start(config);
            try {
                try (held) {
                    await().atMost(4, SECONDS)
                            .during(config.lease())
                            .until(() -> stats.getThreadsAwaitingConnection() == 1);
                }
                var run = job.terminal(5);
                assertThat(run.status()).isEqualTo(RunStatus.SUCCEEDED);
                assertThat(run.steps().get("send").attempt()).isOne();
            } finally {
                CompletableFuture.runAsync(worker::close, Thread::startVirtualThread)
                        .get(5, SECONDS);
            }
        } finally {
            pool.setMaximumPoolSize(max);
        }
        assertThat(calls).hasValue(1);
        assertThat(job.outcomes).containsExactly("delivery.send:succeeded");
    }

    @BeforeAll
    void gateRepliesAtCommit() {
        Durque.migrate(dataSource);
        // In the renewed case the original reply is stale but PostgreSQL still grants authority.
        new JdbcTemplate(dataSource)
                .execute(
                        """
                        CREATE FUNCTION delay_reply() RETURNS trigger LANGUAGE plpgsql AS $$
                        BEGIN
                            IF TG_OP = 'INSERT' AND NEW.worker IN ('renewed', 'expired') THEN
                                PERFORM pg_advisory_xact_lock(17);
                                IF NEW.worker = 'renewed' THEN
                                    UPDATE durque.attempts SET expires_at =
                                        clock_timestamp() + (NEW.expires_at - NEW.started_at)
                                    WHERE fence = NEW.fence;
                                END IF;
                            ELSIF TG_OP = 'UPDATE' AND NEW.worker = 'blocked' THEN
                                PERFORM pg_advisory_xact_lock(17);
                            END IF;
                            RETURN NEW;
                        END; $$;
                        CREATE CONSTRAINT TRIGGER delay_reply AFTER INSERT OR UPDATE ON durque.attempts
                            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.status = 'ACTIVE')
                            EXECUTE FUNCTION delay_reply()
                        """);
    }

    @ParameterizedTest
    @CsvSource({
        "renewed, SUCCEEDED, 0, renewed.send:succeeded",
        "expired, FAILED, 1, unpaired:expired.send:lost",
        "blocked, FAILED, 0, blocked.send:lost"
    })
    void delayedRepliesRespectStoreAuthorityAndAnIndependentWatchdog(
            String stage, RunStatus status, int notEntered, String outcome) throws Exception {
        var gate = new Gate(1);
        var job = new Job(dataSource, stage, Step.named("send", gate).retry(1, Duration.ZERO));
        var config = single(stage, 1000, 50);
        boolean heartbeat = stage.equals("blocked");
        try (var blocker = dataSource.getConnection();
                var sql = blocker.createStatement()) {
            blocker.setAutoCommit(false);
            var lock = "SELECT pg_advisory_xact_lock(17)";
            if (!heartbeat) {
                sql.execute(lock);
            }
            try (var _ = job.start(config)) {
                try (gate) {
                    if (heartbeat) {
                        expect(gate.entered);
                        sql.execute(lock);
                    }
                    String blocked =
                            """
                            SELECT FROM pg_locks WHERE NOT granted
                            AND pg_backend_pid() = ANY (pg_blocking_pids(pid))
                            """;
                    var wait = await().pollInSameThread().atMost(5, SECONDS);
                    wait.during(config.lease())
                            .until(() -> {
                                try (var rows = sql.executeQuery(blocked)) {
                                    return rows.next();
                                }
                            });
                    if (heartbeat) {
                        expect(gate.interrupted); // The watchdog cannot wait for the blocked
                        // heartbeat.
                    }
                } finally {
                    blocker.commit();
                }
                assertThat(job.terminal(10).status()).isEqualTo(status);
            }
        }
        assertThat(gate.entered.getCount()).isEqualTo(notEntered);
        assertThat(job.outcomes).containsExactly(outcome);
    }
}
