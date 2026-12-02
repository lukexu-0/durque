package io.durque.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.DynamicTest.dynamicTest;
import static org.springframework.transaction.TransactionDefinition.PROPAGATION_NOT_SUPPORTED;
import static org.springframework.transaction.support.AbstractPlatformTransactionManager.SYNCHRONIZATION_ALWAYS;
import static org.springframework.transaction.support.AbstractPlatformTransactionManager.SYNCHRONIZATION_NEVER;
import static org.springframework.transaction.support.AbstractPlatformTransactionManager.SYNCHRONIZATION_ON_ACTUAL_TRANSACTION;

import com.zaxxer.hikari.HikariDataSource;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.spring.DurqueClient;
import io.micrometer.observation.ObservationRegistry;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.event.TransactionalEventListener;
import org.springframework.transaction.event.TransactionalEventListenerFactory;
import org.springframework.transaction.support.TransactionTemplate;

class EnlistmentIT extends PostgresIT {
    private final HikariDataSource manualPool = new HikariDataSource();

    @AfterAll
    void closePool() {
        manualPool.close();
    }

    @TestFactory
    List<DynamicTest> onlyTheOwningTransactionCanPublish() {
        manualPool.setJdbcUrl(jdbcUrl);
        manualPool.setUsername(username);
        manualPool.setPassword(password);
        manualPool.setAutoCommit(false);
        var workflow =
                Workflow.builder("audit", 1)
                        .step(Step.named("write", context -> StepResult.complete(context.input())))
                        .build();
        var tests = new ArrayList<DynamicTest>();
        for (boolean autoCommit : List.of(false, true)) {
            var pool = autoCommit ? dataSource : manualPool;
            var other = autoCommit ? manualPool : dataSource;
            var engine = new Durque(pool, List.of(workflow));
            var client = new DurqueClient(engine, pool, ObservationRegistry.NOOP);
            var jdbc = new JdbcTemplate(pool);
            for (int policy :
                    List.of(
                            SYNCHRONIZATION_ALWAYS,
                            SYNCHRONIZATION_ON_ACTUAL_TRANSACTION,
                            SYNCHRONIZATION_NEVER)) {
                var host = transactions(pool, policy);
                String prefix = "autoCommit=" + autoCommit + ",sync=" + policy + ",";
                for (boolean commit : List.of(false, true)) {
                    var request = request(prefix + "commit=" + commit);
                    tests.add(
                            dynamicTest(
                                    request.key(),
                                    () -> {
                                        var id =
                                                host.execute(status -> {
                                                    var submitted = client.submit(request);
                                                    assertThat(engine.find(submitted)).isEmpty();
                                                    if (!commit) {
                                                        status.setRollbackOnly();
                                                    }
                                                    return submitted;
                                                });
                                        assertThat(engine.find(id).isPresent()).isEqualTo(commit);
                                    }));
                }
                tests.add(
                        dynamicTest(
                                prefix + "suspended",
                                () -> {
                                    var suspended =
                                            new TransactionTemplate(host.getTransactionManager());
                                    suspended.setPropagationBehavior(PROPAGATION_NOT_SUPPORTED);
                                    var id =
                                            host.execute(status -> {
                                                status.setRollbackOnly();
                                                return suspended.execute(unused -> {
                                                    jdbc.execute("select 1");
                                                    return client.submit(
                                                            request(prefix + "suspended"));
                                                });
                                            });
                                    assertThat(engine.find(id)).isPresent();
                                }));
                tests.add(
                        dynamicTest(
                                prefix + "unrelated",
                                () -> {
                                    var request = request(prefix + "unrelated");
                                    transactions(other, policy)
                                            .executeWithoutResult(status -> {
                                                // Synchronization can bind a connection just for
                                                // cleanup, not for commit.
                                                jdbc.execute("select 1");
                                                assertThatThrownBy(() -> client.submit(request))
                                                        .isInstanceOf(IllegalStateException.class)
                                                        .hasMessageContaining("DataSource");
                                            });
                                    assertAbsent(jdbc, request);
                                }));
                if (policy != SYNCHRONIZATION_NEVER) {
                    tests.add(
                            dynamicTest(
                                    prefix + "after-commit",
                                    () ->
                                            rejectAfterCommit(
                                                    host,
                                                    jdbc,
                                                    client,
                                                    request(prefix + "after-commit"))));
                }
            }
        }
        return tests;
    }

    private static TransactionTemplate transactions(DataSource pool, int policy) {
        var manager = new DataSourceTransactionManager(pool);
        manager.setTransactionSynchronization(policy);
        return new TransactionTemplate(manager);
    }

    private static Submission request(String key) {
        return new Submission("billing", "audit", 1, key, "data");
    }

    private static void rejectAfterCommit(
            TransactionTemplate host, JdbcTemplate jdbc, DurqueClient client, Submission request) {
        class Listener {
            Throwable failure;

            @TransactionalEventListener
            void submit(Submission event) {
                // Spring logs, rather than propagates, exceptions from completion callbacks.
                failure = catchThrowable(() -> client.submit(event));
            }
        }
        try (var events = new AnnotationConfigApplicationContext()) {
            var listener = new Listener();
            events.register(TransactionalEventListenerFactory.class);
            events.registerBean(Listener.class, () -> listener);
            events.refresh();
            host.executeWithoutResult(status -> {
                jdbc.execute("select 1");
                events.publishEvent(request);
            });
            assertThat(listener.failure)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("transaction completion");
        }
        assertAbsent(jdbc, request);
    }

    private static void assertAbsent(JdbcTemplate jdbc, Submission request) {
        assertThat(
                        jdbc.queryForObject(
                                "select count(*) from durque.runs where tenant = ? and request_key = ?",
                                Integer.class,
                                request.tenant(),
                                request.key()))
                .isZero();
    }
}
