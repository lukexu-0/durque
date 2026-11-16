package io.durque.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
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
import java.util.concurrent.atomic.AtomicReference;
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

    @Test
    void managedWorkerMeasuresRealRetriesAndScopesTheOpenTelemetrySpanToTheHandler() {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var failedSpanId = new AtomicReference<String>();
        var workflow =
                Workflow.builder("report", 1)
                        .step(
                                Step.named(
                                                "render",
                                                context -> {
                                                    if (context.attempt() == 1) {
                                                        failedSpanId.set(
                                                                Span.current()
                                                                        .getSpanContext()
                                                                        .getSpanId());
                                                        throw new IllegalStateException(
                                                                "retry once");
                                                    }
                                                    entered.countDown();
                                                    if (!release.await(10, TimeUnit.SECONDS)) {
                                                        throw new IllegalStateException(
                                                                "handler not released");
                                                    }
                                                    return StepResult.complete(
                                                            Span.current()
                                                                    .getSpanContext()
                                                                    .getSpanId());
                                                })
                                        .retry(2, Duration.ZERO))
                        .build();
        var exporter = InMemorySpanExporter.create();
        try (var provider =
                SdkTracerProvider.builder()
                        .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                        .build()) {
            var tracer =
                    new OtelTracer(
                            provider.get("spring-it"),
                            new OtelCurrentTraceContext(),
                            new Slf4JEventListener()::onEvent);
            var observations = ObservationRegistry.create();
            observations
                    .observationConfig()
                    .observationHandler(new DefaultTracingObservationHandler(tracer));
            host().withBean(Workflow.class, () -> workflow)
                    .withBean(SimpleMeterRegistry.class, SimpleMeterRegistry::new)
                    .withBean(ObservationRegistry.class, () -> observations)
                    .withPropertyValues(
                            "durque.worker.id=reports",
                            "durque.worker.min-concurrency=3",
                            "durque.worker.max-concurrency=3",
                            "durque.worker.poll-interval=10ms",
                            "durque.worker.lease=5s",
                            "durque.worker.target-latency=1s")
                    .run(context -> {
                        assertThat(context).hasNotFailed().hasSingleBean(Worker.class);
                        var engine = context.getBean(Durque.class);
                        var meters = context.getBean(SimpleMeterRegistry.class);
                        var client = context.getBean(DurqueClient.class);
                        UUID id =
                                client.submit(
                                        new Submission(
                                                "private", "report", 1, "private-key", "payload"));
                        try {
                            assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
                            assertThat(meters.get("durque.worker.limit").gauge().value())
                                    .isEqualTo(3);
                            assertThat(meters.get("durque.worker.active").gauge().value())
                                    .isEqualTo(1);
                        } finally {
                            release.countDown();
                        }
                        await().atMost(Duration.ofSeconds(10))
                                .untilAsserted(() -> {
                                    assertThat(meters.get("durque.worker.active").gauge().value())
                                            .isZero();
                                    assertThat(meters.find("durque.attempts").timers()).hasSize(2);
                                    assertThat(exporter.getFinishedSpanItems())
                                            .extracting(SpanData::getName)
                                            .contains(
                                                    "durque.submit",
                                                    "durque.attempt",
                                                    "durque.attempt");
                                });
                        for (var outcome : new String[] {"succeeded", "failed"}) {
                            var timer =
                                    meters.get("durque.attempts")
                                            .tags(
                                                    "workflow",
                                                    "report",
                                                    "step",
                                                    "render",
                                                    "outcome",
                                                    outcome,
                                                    "speculative",
                                                    "false",
                                                    "compensation",
                                                    "false")
                                            .timer();
                            assertThat(timer.count()).isOne();
                            assertThat(timer.getId().getTags()).hasSize(5);
                        }
                        var succeededSpanId =
                                engine.find(id).orElseThrow().steps().get("render").output();
                        var spans = exporter.getFinishedSpanItems();
                        var submit =
                                spans.stream()
                                        .filter(span -> span.getName().equals("durque.submit"))
                                        .findFirst()
                                        .orElseThrow();
                        assertThat(spans)
                                .filteredOn(span -> span.getName().equals("durque.attempt"))
                                .allSatisfy(span -> {
                                    assertThat(span.getTraceId()).isEqualTo(submit.getTraceId());
                                    assertThat(span.getParentSpanId())
                                            .isEqualTo(submit.getSpanId());
                                    assertThat(span.getParentSpanContext().isRemote()).isTrue();
                                })
                                .extracting(
                                        SpanData::getSpanId,
                                        span ->
                                                span.getAttributes()
                                                        .get(AttributeKey.stringKey("outcome")))
                                .containsExactlyInAnyOrder(
                                        tuple(failedSpanId.get(), "failed"),
                                        tuple(succeededSpanId, "succeeded"));
                    });
        }
    }

    @Test
    void hostTransactionCommitsOrRollsBackBusinessDataAndSubmissionTogether() {
        var workflow =
                Workflow.builder("journal", 1)
                        .step(
                                Step.named(
                                        "publish", context -> StepResult.complete(context.input())))
                        .build();
        host().withBean(Workflow.class, () -> workflow)
                .withPropertyValues("durque.worker.enabled=false")
                .run(context -> {
                    assertThat(context).hasNotFailed().doesNotHaveBean(Worker.class);
                    var hostMigrations = context.getBean(Flyway.class).info();
                    assertThat(hostMigrations.applied()).hasSize(1);
                    assertThat(hostMigrations.current().getDescription()).isEqualTo("Journal");
                    var jdbc = context.getBean(JdbcTemplate.class);
                    var transactions =
                            new TransactionTemplate(
                                    context.getBean(PlatformTransactionManager.class));
                    var client = context.getBean(DurqueClient.class);
                    var engine = context.getBean(Durque.class);

                    UUID aborted =
                            transactions.execute(status -> {
                                jdbc.update("insert into journal values ('abort')");
                                UUID id =
                                        client.submit(
                                                new Submission(
                                                        "books", "journal", 1, "abort", "first"));
                                status.setRollbackOnly();
                                return id;
                            });
                    assertThat(engine.find(aborted)).isEmpty();

                    UUID committed =
                            transactions.execute(status -> {
                                jdbc.update("insert into journal values ('keep')");
                                UUID id =
                                        client.submit(
                                                new Submission(
                                                        "books", "journal", 1, "keep", "second"));
                                // A different physical connection must not see the submission yet.
                                assertThat(engine.find(id)).isEmpty();
                                return id;
                            });
                    assertThat(jdbc.queryForList("select entry from journal", String.class))
                            .containsExactly("keep");
                    assertThat(engine.find(committed).orElseThrow().input()).isEqualTo("second");
                });
    }
}
