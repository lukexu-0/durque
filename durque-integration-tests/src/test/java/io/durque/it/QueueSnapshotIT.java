package io.durque.it;

import static io.durque.Step.named;
import static io.durque.StepResult.complete;
import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariDataSource;
import io.durque.Submission;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.postgres.Lease;
import io.durque.postgres.QueueSnapshot;
import io.durque.spring.DurqueAutoConfiguration;
import io.micrometer.core.instrument.MockClock;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.datasource.DelegatingDataSource;

@Execution(ExecutionMode.SAME_THREAD)
class QueueSnapshotIT extends PostgresIT {
    private static final QueueSnapshot EMPTY = new QueueSnapshot(0, 0, 0, 0, Duration.ZERO);

    @AfterEach
    void resetQueues() {
        jdbc.execute("TRUNCATE durque.tenants, durque.definitions CASCADE");
    }

    private static Lease claim(Durque engine) {
        return engine.claim("snapshot", Duration.ofMinutes(5)).orElseThrow();
    }

    @Test
    void compensationIsDueThenDelayedOnRetryWithoutCountingFinishedAttempts() {
        var flow =
                Workflow.builder("booking", 1)
                        .step(
                                named("reserve", _ -> complete("ticket"))
                                        .compensate(_ -> complete("released"))
                                        .retry(2, Duration.ofHours(1)))
                        .step(
                                named("issue", _ -> complete("issued"))
                                        .after("reserve")
                                        .retry(1, Duration.ZERO))
                        .build();
        var engine = new Durque(dataSource, List.of(flow));
        assertThat(engine.queueSnapshot()).isEqualTo(EMPTY);
        engine.submit(new Submission("store", "booking", 1, "sale", ""));
        assertThat(engine.complete(claim(engine), complete("ticket"))).isTrue();
        assertThat(engine.fail(claim(engine), new IllegalStateException("issue"))).isTrue();
        assertThat(engine.queueSnapshot().due()).isOne();

        var release = claim(engine);
        assertThat(release.compensating()).isTrue();
        assertThat(engine.queueSnapshot()).isEqualTo(new QueueSnapshot(0, 0, 1, 0, Duration.ZERO));
        assertThat(engine.fail(release, new IllegalStateException("release"))).isTrue();
        assertThat(engine.queueSnapshot()).isEqualTo(new QueueSnapshot(0, 1, 0, 0, Duration.ZERO));
        engine.pauseTenant("store", true);
        assertThat(engine.queueSnapshot()).isEqualTo(EMPTY);
    }

    private static Workflow queue() {
        return Workflow.builder("queue", 1)
                .step(named("copy", _ -> complete("copied")).speculateAfter(Duration.ofHours(1)))
                .step(named("notify", _ -> complete("sent")).delay(Duration.ofHours(1)))
                .build();
    }

    @Test
    void pauseHidesBacklogButNotPhysicalLeasesOrOutstandingRecovery() {
        var engine = new Durque(dataSource, List.of(queue()));
        var run = engine.submit(new Submission("store", "queue", 1, "running", ""));
        var primary = claim(engine);
        jdbc.update(
                "UPDATE durque.steps SET hedge_at = statement_timestamp() WHERE run_id = ? AND name = 'copy'",
                run);
        // An eligible hedge is not another ready step, but a claimed hedge owns its own slot.
        assertThat(engine.queueSnapshot()).isEqualTo(new QueueSnapshot(0, 1, 1, 0, Duration.ZERO));
        assertThat(claim(engine).speculative()).isTrue();
        assertThat(engine.queueSnapshot().active()).isEqualTo(2);

        engine.submit(new Submission("store", "queue", 1, "waiting", ""));
        engine.pauseTenant("store", true);
        jdbc.update(
                "UPDATE durque.attempts SET expires_at = statement_timestamp() WHERE fence = ?",
                primary.fence());
        assertThat(engine.queueSnapshot()).isEqualTo(new QueueSnapshot(0, 0, 1, 1, Duration.ZERO));
        engine.pauseTenant("store", false);
        assertThat(engine.reconcile(1)).isOne();
        var snapshot = engine.queueSnapshot();
        assertThat(snapshot.due()).isOne();
        assertThat(snapshot.delayed()).isEqualTo(2);
        assertThat(snapshot.active()).isOne();
        assertThat(snapshot.expired()).isZero();
    }
}
