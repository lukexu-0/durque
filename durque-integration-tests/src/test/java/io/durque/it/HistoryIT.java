package io.durque.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.durque.IdempotencyConflictException;
import io.durque.RunStatus;
import io.durque.RunView;
import io.durque.SqlEffect;
import io.durque.Step;
import io.durque.StepContext;
import io.durque.StepResult;
import io.durque.StepStatus;
import io.durque.StepView;
import io.durque.Submission;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.postgres.Lease;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.jdbc.core.JdbcTemplate;

class HistoryIT extends PostgresIT {
    static final Duration LEASE = Duration.ofSeconds(30);

    // No uniqueness constraint: even identical duplicate effects must be visible, in order.
    static final class Fixture {
        final Durque engine;
        final JdbcTemplate sql;

        Fixture(DataSource source, List<Workflow> workflows) {
            engine = new Durque(source, workflows);
            sql = new JdbcTemplate(source);
            sql.execute(
                    """
                    create table journal(seq bigint generated always as identity, run_id uuid not null,
                        entry text not null check (entry <> 'invalid'))
                    """);
        }

        void reset() {
            sql.execute("truncate journal, durque.tenants, durque.definitions cascade");
        }

        List<String> entries(UUID id) {
            String query = "select entry from journal where run_id = ? order by seq";
            return sql.queryForList(query, String.class, id);
        }

        RunView view(UUID id) {
            return engine.find(id).orElseThrow();
        }

        Lease claim() {
            return engine.claim("worker", LEASE).orElseThrow();
        }

        void finish(Lease lease) throws Exception {
            assertThat(engine.complete(lease, engine.invoke(lease))).isTrue();
        }

        void succeeded(UUID id, String step, String output, List<String> writes) {
            var run = view(id);
            assertThat(run.status()).isEqualTo(RunStatus.SUCCEEDED);
            assertThat(run.steps().get(step).output()).isEqualTo(output);
            assertThat(entries(id)).isEqualTo(writes);
        }
    }

    static SqlEffect write(UUID id, String... entries) {
        return c -> {
            try (var insert =
                    c.prepareStatement("insert into journal(run_id, entry) values (?, ?)")) {
                insert.setObject(1, id);
                for (var entry : entries) {
                    insert.setString(2, entry);
                    insert.executeUpdate();
                }
            }
        };
    }

    static StepResult paid(StepContext ctx, String output, String entry) {
        return StepResult.complete(output).withEffect(write(ctx.runId(), entry));
    }

    private static StepResult authorize(StepContext ctx) {
        var grant = StepResult.routed("allow", "grant-" + ctx.input());
        return grant.withEffect(write(ctx.runId(), "authorized"));
    }

    private static StepResult publish(StepContext ctx) {
        String output = ctx.outputs().get("authorize") + ":" + ctx.checkpoint();
        return paid(ctx, output, output);
    }

    private Fixture db;
    private Durque engine;
    private List<Workflow> workflows;
    private UUID id;

    @BeforeAll
    void open() {
        var auth = Step.named("authorize", HistoryIT::authorize).retry(1, Duration.ZERO);
        auth.compensate(ctx -> paid(ctx, "released", "released"));
        var deny = Step.named("deny", ctx -> StepResult.complete("denied"));
        var publish = Step.named("publish", HistoryIT::publish).retry(1, Duration.ZERO);
        var report = Workflow.builder("report", 1).step(auth).step(deny.when("authorize", "deny"));
        workflows = List.of(report.step(publish.when("authorize", "allow")).build());
        db = new Fixture(dataSource, workflows);
        engine = db.engine;
    }

    @BeforeEach
    void submit() {
        db.reset();
        id = engine.submit(request("original"));
    }

    private static Submission request(String key) {
        return new Submission("reports", "report", 1, key, "Q1");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3})
    void everyPrefixReplaysAfterRestartAndForksIndependently(int cut) throws Exception {
        var states = new ArrayList<>(List.of(db.view(id)));
        var authorize = db.claim();
        states.add(db.view(id));
        assertThat(states.getFirst().steps().get("authorize").status()).isEqualTo(StepStatus.READY);
        assertThat(states.getLast().steps().get("authorize").status())
                .isEqualTo(StepStatus.RUNNING);
        db.finish(authorize);
        states.add(db.view(id));
        var source = db.claim();
        states.add(db.view(id));
        var writes = new ArrayList<>(List.of("authorized"));
        for (int page = 1; page <= cut + 1; page++) {
            writes.add(save(source, page));
            states.add(db.view(id));
        }
        var selected = states.get(states.size() - 2);
        String progress = cut == 0 ? null : "page-" + cut;
        var step = selected.steps().get("publish");
        assertThat(step.status()).isEqualTo(StepStatus.RUNNING);
        assertThat(step.checkpoint()).isEqualTo(progress);
        var branch = resume(source, selected, cut, false);
        resume(source, selected, cut, true);
        db.finish(source);
        states.add(db.view(id));
        String output = "grant-Q1:page-" + (cut + 1);
        writes.add(output);
        var reopened = new Durque(dataSource, workflows);
        assertThat(reopened.fork(id, selected.revision(), "branch")).isEqualTo(branch);
        var history = reopened.history(id);
        assertThat(history).hasSameSizeAs(states);
        for (int i = 0; i < states.size(); i++) {
            assertThat(history.get(i).revision()).isEqualTo(i + 1L);
            assertThat(reopened.at(id, i + 1L)).isEqualTo(states.get(i));
        }
        long revision = states.getLast().revision();
        assertThatThrownBy(() -> reopened.at(id, revision + 1))
                .isInstanceOf(NoSuchElementException.class);
        var copy = reopened.fork(id, revision, "archive");
        assertThat(reopened.claim("worker", LEASE)).isEmpty();
        db.succeeded(id, "publish", output, writes);
        db.succeeded(copy, "publish", output, List.of());
    }

    private UUID resume(Lease source, RunView selected, int cut, boolean advance) throws Exception {
        var live = db.view(id);
        var progress = selected.steps().get("publish").checkpoint();
        String key = advance ? "extend" : "branch";
        var child = engine.fork(id, selected.revision(), key);
        assertThat(child).isNotEqualTo(id);
        assertThat(engine.fork(id, selected.revision(), key)).isEqualTo(child);
        conflict(() -> engine.fork(id, live.revision(), key));
        conflict(() -> engine.submit(request(key)));
        var fork = db.view(child);
        assertThat(fork.parentId()).isEqualTo(id);
        assertThat(fork.parentRevision()).isEqualTo(selected.revision());
        assertThat(fork.input()).isEqualTo("Q1");
        assertThat(fork.key()).isEqualTo(key);
        var grant =
                new StepView(
                        "authorize",
                        StepStatus.SUCCEEDED,
                        0,
                        "grant-Q1",
                        "allow",
                        null,
                        null,
                        null);
        assertThat(fork.steps().get("authorize")).isEqualTo(grant);
        assertThat(fork.steps().get("deny").status()).isEqualTo(StepStatus.SKIPPED);
        var pending = fork.steps().get("publish");
        assertThat(pending.status()).isEqualTo(StepStatus.READY);
        assertThat(pending.attempt()).isZero();
        assertThat(pending.checkpoint()).isEqualTo(progress);
        var branch = db.claim();
        assertThat(branch.runId()).isEqualTo(child);
        assertThat(branch.attempt()).isOne();
        assertThat(branch.fence()).isNotEqualTo(source.fence());
        var leased = db.view(child);
        for (int page = cut; page > 0; page--) {
            save(branch, page);
        }
        assertThat(db.view(child)).isEqualTo(leased);
        assertThat(db.entries(child)).isEmpty();
        String last = advance ? save(branch, cut + 1) : progress;
        db.finish(branch);
        String output = "grant-Q1:" + last;
        db.succeeded(child, "publish", output, advance ? List.of(last, output) : List.of(output));
        assertThat(db.view(id)).isEqualTo(live);
        assertThat(engine.at(child, fork.revision())).isEqualTo(fork);
        return child;
    }

    static void conflict(Runnable action) {
        assertThatThrownBy(action::run).isInstanceOf(IdempotencyConflictException.class);
    }

    private String save(Lease lease, int page) {
        String token = "page-" + page;
        engine.checkpoint(lease, token, write(lease.runId(), token));
        return token;
    }

    @ParameterizedTest
    @EnumSource(
            value = RunStatus.class,
            names = {"COMPENSATED", "COMPENSATION_FAILED"})
    void onlyTheOwnerCanUndoAndFailurePathsCannotBeForked(RunStatus outcome) throws Exception {
        db.finish(db.claim());
        var source = db.claim();
        var child = engine.fork(id, db.view(id).revision(), "alternative");
        var branch = db.claim();
        assertThat(branch.runId()).isEqualTo(child);
        assertThat(engine.fail(branch, new IllegalStateException("declined"))).isTrue();
        rejected(child, RunStatus.FAILED);
        assertThat(db.entries(child)).isEmpty();
        assertThat(engine.fail(source, new IllegalStateException("declined"))).isTrue();
        rejected(id, RunStatus.COMPENSATING);
        var undo = db.claim();
        assertThat(undo.runId()).isEqualTo(id);
        assertThat(undo.compensating()).isTrue();
        if (outcome == RunStatus.COMPENSATED) {
            db.finish(undo);
            assertThat(db.entries(id)).containsExactly("authorized", "released");
        } else {
            assertThat(engine.fail(undo, new IllegalStateException("release rejected"))).isTrue();
            assertThat(db.entries(id)).containsExactly("authorized");
        }
        rejected(id, outcome);
    }

    private void rejected(UUID run, RunStatus status) {
        var state = db.view(run);
        assertThat(state.status()).isEqualTo(status);
        assertThatThrownBy(() -> engine.fork(run, state.revision(), "after-" + status))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
