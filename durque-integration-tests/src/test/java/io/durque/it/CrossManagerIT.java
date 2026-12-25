package io.durque.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.transaction.TransactionDefinition.PROPAGATION_REQUIRES_NEW;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.spring.DurqueClient;
import io.micrometer.observation.ObservationRegistry;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

class CrossManagerIT extends PostgresIT {
    private HikariDataSource poolB;
    private JdbcTemplate jdbcB;
    private DurqueClient clientA;
    private DurqueClient clientB;
    private TransactionTemplate transactionsA;
    private TransactionTemplate transactionsB;

    @BeforeAll
    void createSecondManager() {
        var config = new HikariConfig();
        config.setJdbcUrl(jdbcUrl);
        config.setUsername(username);
        config.setPassword(password);
        config.setMaximumPoolSize(4);
        config.setMinimumIdle(1);
        config.setConnectionTimeout(5000);
        poolB = new HikariDataSource(config);
        jdbcB = new JdbcTemplate(poolB);

        var workflow =
                Workflow.builder("audit", 1)
                        .step(Step.named("write", context -> StepResult.complete(context.input())))
                        .build();
        var engineA = new Durque(dataSource, List.of(workflow));
        var engineB = new Durque(poolB, List.of(workflow));
        clientA = new DurqueClient(engineA, dataSource, ObservationRegistry.NOOP);
        clientB = new DurqueClient(engineB, poolB, ObservationRegistry.NOOP);

        transactionsA = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        transactionsB = new TransactionTemplate(new DataSourceTransactionManager(poolB));
        transactionsB.setPropagationBehavior(PROPAGATION_REQUIRES_NEW);
    }

    @AfterAll
    void closeSecondPool() {
        if (poolB != null) {
            poolB.close();
        }
    }

    @ParameterizedTest
    @CsvSource({"A,false", "A,true", "B,false", "B,true"})
    void rejectAmbiguousCrossManagerTransactions(String caller, boolean commitInner) {
        var rejected = request("ambiguous-" + caller + "-" + commitInner);
        var accepted = request("outer-a-" + caller + "-" + commitInner);
        var client = caller.equals("A") ? clientA : clientB;
        var acceptedId =
                transactionsA.execute(outer -> {
                    transactionsB.executeWithoutResult(inner -> {
                        assertThatThrownBy(() -> client.submit(rejected))
                                .isInstanceOf(IllegalStateException.class);
                        assertCount(rejected, 0);
                        if (!commitInner) {
                            inner.setRollbackOnly();
                        }
                    });
                    return clientA.submit(accepted);
                });
        assertThat(acceptedId).isNotNull();
        assertCount(rejected, 0);
        assertCount(accepted, 1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void cleanupOnlyBindingDoesNotBlockManagerA(boolean commitOuter) {
        var request = request("cleanup-only-" + commitOuter);
        var id =
                transactionsA.execute(outer -> {
                    jdbcB.execute("select 1");
                    var submitted = clientA.submit(request);
                    if (!commitOuter) {
                        outer.setRollbackOnly();
                    }
                    return submitted;
                });
        assertThat(id).isNotNull();
        assertCount(request, commitOuter ? 1 : 0);
    }

    private static Submission request(String key) {
        return new Submission("billing", "audit", 1, key, "data");
    }

    private void assertCount(Submission request, int expected) {
        String query = "SELECT count(*) FROM durque.runs WHERE tenant = ? and request_key = ?";
        for (var db : List.of(jdbc, jdbcB)) {
            assertThat(db.queryForObject(query, Integer.class, request.tenant(), request.key()))
                    .isEqualTo(expected);
        }
    }
}
