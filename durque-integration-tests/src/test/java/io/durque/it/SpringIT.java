package io.durque.it;

import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.groupingBy;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariDataSource;
import io.durque.RunStatus;
import io.durque.Step;
import io.durque.StepContext;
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
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.assertj.core.groups.Tuple;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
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

    private ApplicationContextRunner host(String name, Step.Builder step) {
        return host().withBean(Workflow.class, () -> Workflow.builder(name, 1).step(step).build());
    }

    private ApplicationContextRunner passive(String name, String step) {
        return host(name, Step.named(step, c -> StepResult.complete(c.input())))
                .withPropertyValues("durque.worker.enabled=false");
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
        var tx = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        var request = new Submission("billing", "audit", 1, "event", "data");
        passive("audit", "write")
                .run(app -> {
                    var client = app.getBean(DurqueClient.class);
                    tx.executeWithoutResult(status ->
                            assertThatThrownBy(() -> client.submit(request))
                                    .isInstanceOf(IllegalStateException.class)
                                    .hasMessageContaining("DataSource"));
                });
    }

    @Test
    void workerFollowsContextLifecycleAndCountsDatabaseOutages() {
        var meters = new SimpleMeterRegistry();
        var request = new Submission("shipping", "invoice", 1, "invoice", "data");
        host("invoice", Step.named("send", c -> StepResult.complete("sent")))
                .withBean(SimpleMeterRegistry.class, () -> meters)
                .withPropertyValues("durque.worker.poll-interval=25ms")
                .run(context -> {
                    var engine = context.getBean(Durque.class);
                    context.stop();
                    assertThat(meters.get("durque.worker.limit").gauge().value()).isZero();
                    var id = engine.submit(request);
                    context.start();
                    await().atMost(10, SECONDS).until(() -> succeeded(engine, id));

                    var outages = meters.get("durque.unavailable").counter();
                    assertThat(outages.count()).isZero();
                    context.getBean(HikariDataSource.class).close();
                    await().atMost(5, SECONDS).until(() -> outages.count() > 0);
                });
    }

    private static boolean succeeded(Durque engine, UUID id) {
        return engine.find(id).orElseThrow().status() == RunStatus.SUCCEEDED;
    }

    @Test
    void managedWorkerRetriesStayUnderTheirOwnSubmission() {
        var reports = new Reports();
        try (var provider =
                SdkTracerProvider.builder()
                        .addSpanProcessor(SimpleSpanProcessor.create(reports.exporter))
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
            host("report", Step.named("render", reports::render).retry(3, Duration.ZERO))
                    .withBean(SimpleMeterRegistry.class, () -> reports.meters)
                    .withBean(ObservationRegistry.class, () -> observations)
                    .withPropertyValues(
                            "durque.worker.id=reports",
                            "durque.worker.min-concurrency=3",
                            "durque.worker.max-concurrency=3",
                            "durque.worker.poll-interval=10ms",
                            "durque.worker.lease=5s",
                            "durque.worker.target-latency=1s")
                    .run(reports::verify);
        }
    }

    private static final class Reports {
        final SimpleMeterRegistry meters = new SimpleMeterRegistry();
        final InMemorySpanExporter exporter = InMemorySpanExporter.create();
        final ConcurrentLinkedQueue<Tuple> expected = new ConcurrentLinkedQueue<>();
        volatile WorkerIT.Gate gate;
        volatile int retries;

        StepResult render(StepContext step) throws InterruptedException {
            var id = Span.current().getSpanContext().getSpanId();
            if (step.attempt() <= retries) {
                expected.add(tuple(id, "failed"));
                throw new IllegalStateException("retry");
            }
            gate.run(step);
            return StepResult.complete(id);
        }

        void verify(AssertableApplicationContext app) throws InterruptedException {
            assertThat(app).hasNotFailed().hasSingleBean(Worker.class);
            var client = app.getBean(DurqueClient.class);
            var engine = app.getBean(Durque.class);
            var active = meters.get("durque.worker.active").gauge();
            int failures = 0;
            for (var key : List.of("private-key", "another-key")) {
                retries++;
                failures += retries;
                expected.clear();
                exporter.reset();
                var parent =
                        SpanContext.createFromRemoteParent(
                                "%032x".formatted(retries),
                                "%016x".formatted(retries),
                                TraceFlags.getSampled(),
                                TraceState.getDefault());
                UUID id;
                try (var held = new WorkerIT.Gate(1);
                        var _ = Span.wrap(parent).makeCurrent()) {
                    gate = held;
                    id = client.submit(new Submission("private", "report", 1, key, "payload"));
                    assertThat(Span.current().getSpanContext()).isEqualTo(parent);
                    WorkerIT.expect(held.entered);
                    assertThat(meters.get("durque.worker.limit").gauge().value()).isEqualTo(3);
                    await().atMost(5, SECONDS).until(() -> active.value() == 1);
                }
                await().atMost(10, SECONDS)
                        .until(() -> active.value() == 0 && succeeded(engine, id));
                assertThat(meters.find("durque.attempts").timers()).hasSize(2);
                count("succeeded", retries);
                count("failed", failures);
                var output = engine.find(id).orElseThrow().steps().get("render").output();
                expected.add(tuple(output, "succeeded"));
                checkSpans(parent);
            }
        }

        void count(String outcome, int total) {
            var timer =
                    meters.get("durque.attempts")
                            .tags("workflow", "report", "step", "render")
                            .tags("speculative", "false", "compensation", "false")
                            .tag("outcome", outcome)
                            .timer();
            assertThat(timer.count()).isEqualTo(total);
            assertThat(timer.getId().getTags()).hasSize(5);
        }

        void checkSpans(SpanContext parent) {
            var finished = exporter.getFinishedSpanItems();
            var spans = finished.stream().collect(groupingBy(SpanData::getName));
            assertThat(spans.get("durque.submit")).hasSize(1);
            var submit = spans.get("durque.submit").getFirst();
            assertThat(submit.getTraceId()).isEqualTo(parent.getTraceId());
            assertThat(submit.getParentSpanId()).isEqualTo(parent.getSpanId());
            var attempts = spans.get("durque.attempt");
            assertThat(attempts).hasSize(retries + 1);
            assertThat(attempts).extracting(SpanData::getSpanId).doesNotHaveDuplicates();
            for (var span : attempts) {
                assertThat(span.getTraceId()).isEqualTo(submit.getTraceId());
                assertThat(span.getParentSpanId()).isEqualTo(submit.getSpanId());
                assertThat(span.getParentSpanContext().isRemote()).isTrue();
            }
            var outcome = AttributeKey.stringKey("outcome");
            assertThat(attempts)
                    .extracting(SpanData::getSpanId, span -> span.getAttributes().get(outcome))
                    .containsExactlyInAnyOrderElementsOf(expected);
        }
    }

    @Test
    void hostTransactionCommitsOrRollsBackBusinessDataAndSubmissionTogether() {
        passive("journal", "publish")
                .run(app -> {
                    assertThat(app).hasNotFailed().doesNotHaveBean(Worker.class);
                    var migrations = app.getBean(Flyway.class).info();
                    assertThat(migrations.applied()).hasSize(1);
                    assertThat(migrations.current().getDescription()).isEqualTo("Journal");
                    var engine = app.getBean(Durque.class);
                    assertThat(engine.find(write(app, "abort", "first", true))).isEmpty();
                    var committed = write(app, "keep", "second", false);
                    var jdbc = app.getBean(JdbcTemplate.class);
                    assertThat(jdbc.queryForList("select entry from journal", String.class))
                            .containsExactly("keep");
                    assertThat(engine.find(committed).orElseThrow().input()).isEqualTo("second");
                });
    }

    private static UUID write(
            AssertableApplicationContext app, String key, String data, boolean abort) {
        var tx = new TransactionTemplate(app.getBean(PlatformTransactionManager.class));
        var client = app.getBean(DurqueClient.class);
        return tx.execute(status -> {
            app.getBean(JdbcTemplate.class).update("insert into journal values (?)", key);
            var id = client.submit(new Submission("books", "journal", 1, key, data));
            // A different physical connection must not see the submission yet.
            assertThat(app.getBean(Durque.class).find(id)).isEmpty();
            if (abort) {
                status.setRollbackOnly();
            }
            return id;
        });
    }
}
