package io.durque.it;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariDataSource;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.spring.DurqueClient;
import io.micrometer.observation.ObservationRegistry;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

class EnlistmentIT extends PostgresIT {
    @Test
    void rejectsAConnectionBoundByAnEarlierQueryButNotEnlistedInTheHostTransaction() {
        try (var durquePool = new HikariDataSource()) {
            durquePool.setJdbcUrl(jdbcUrl);
            durquePool.setUsername(username);
            durquePool.setPassword(password);
            durquePool.setAutoCommit(false);
            var workflow =
                    Workflow.builder("audit", 1)
                            .step(
                                    Step.named(
                                            "write",
                                            context -> StepResult.complete(context.input())))
                            .build();
            var engine = new Durque(durquePool, List.of(workflow));
            var client = new DurqueClient(engine, durquePool, ObservationRegistry.NOOP);
            var host = new TransactionTemplate(new DataSourceTransactionManager(dataSource));

            host.executeWithoutResult(status -> {
                // Spring binds this connection for cleanup, but only the host pool will commit.
                new JdbcTemplate(durquePool).execute("select 1");
                var submission = new Submission("billing", "audit", 1, "event", "data");
                assertThatThrownBy(() -> client.submit(submission))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("DataSource");
            });
        }
    }
}
