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
}
