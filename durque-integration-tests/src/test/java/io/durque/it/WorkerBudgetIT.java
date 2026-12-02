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
}
