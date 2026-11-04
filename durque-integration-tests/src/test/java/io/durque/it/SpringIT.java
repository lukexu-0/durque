package io.durque.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariDataSource;
import io.durque.RunStatus;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.Worker;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.spring.DurqueClient;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.tracing.handler.DefaultTracingObservationHandler;
import io.micrometer.tracing.otel.bridge.OtelCurrentTraceContext;
import io.micrometer.tracing.otel.bridge.OtelTracer;
import io.micrometer.tracing.otel.bridge.Slf4JEventListener;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.sql.SQLException;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

class SpringIT extends PostgresIT {
    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class HostApplication {}

    static final class JournalMigration extends BaseJavaMigration {
        @Override
        protected void init() {
            extractVersionAndDescription("V1__Journal", "V", false);
        }

        @Override
        public void migrate(Context context) throws SQLException {
            try (var statement = context.getConnection().createStatement()) {
                statement.execute("create table journal (entry text primary key)");
            }
        }
    }

    private ApplicationContextRunner host() {
        return new ApplicationContextRunner()
                .withUserConfiguration(HostApplication.class)
                .withPropertyValues(
                        "spring.datasource.url=" + jdbcUrl,
                        "spring.datasource.username=" + username,
                        "spring.datasource.password=" + password,
                        "spring.datasource.hikari.minimum-idle=1")
                .withBean(JournalMigration.class, JournalMigration::new);
    }

    @Test
    void hostWithoutWorkflowsKeepsItsOwnFlywayAndDoesNotStartDurque() {
        host().run(context ->
                assertThat(context)
                        .hasNotFailed()
                        .hasSingleBean(Flyway.class)
                        .doesNotHaveBean(Durque.class)
                        .doesNotHaveBean(DurqueClient.class)
                        .doesNotHaveBean(Worker.class));
    }

    @Test
    void doesNotSilentlySubmitOutsideATransactionOnAnotherDataSource() {
        var workflow =
                Workflow.builder("audit", 1)
                        .step(Step.named("write", context -> StepResult.complete(context.input())))
                        .build();
        host().withBean(Workflow.class, () -> workflow)
                .withPropertyValues("durque.worker.enabled=false")
                .run(context -> {
                    var client = context.getBean(DurqueClient.class);
                    var transactions =
                            new TransactionTemplate(new DataSourceTransactionManager(dataSource));
                    transactions.executeWithoutResult(status ->
                            assertThatThrownBy(() ->
                                            client.submit(
                                                    new Submission(
                                                            "billing", "audit", 1, "event",
                                                            "data")))
                                    .isInstanceOf(IllegalStateException.class)
                                    .hasMessageContaining("DataSource"));
                });
    }

    @Test
    void workerFollowsContextLifecycleAndCountsDatabaseOutages() {
        var workflow =
                Workflow.builder("invoice", 1)
                        .step(Step.named("send", context -> StepResult.complete("sent")))
                        .build();
        host().withBean(Workflow.class, () -> workflow)
                .withBean(SimpleMeterRegistry.class, SimpleMeterRegistry::new)
                .withPropertyValues("durque.worker.poll-interval=25ms")
                .run(context -> {
                    var engine = context.getBean(Durque.class);
                    var meters = context.getBean(SimpleMeterRegistry.class);
                    context.stop();
                    assertThat(meters.get("durque.worker.limit").gauge().value()).isZero();
                    var id =
                            engine.submit(
                                    new Submission("shipping", "invoice", 1, "invoice", "data"));
                    context.start();
                    await().atMost(Duration.ofSeconds(10))
                            .until(() ->
                                    engine.find(id).orElseThrow().status() == RunStatus.SUCCEEDED);

                    var outages = meters.get("durque.unavailable").counter();
                    assertThat(outages.count()).isZero();
                    context.getBean(HikariDataSource.class).close();
                    await().atMost(Duration.ofSeconds(5)).until(() -> outages.count() > 0);
                });
    }
}
