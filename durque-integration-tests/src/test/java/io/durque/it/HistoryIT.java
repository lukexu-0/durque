package io.durque.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.durque.HistoryEntry;
import io.durque.IdempotencyConflictException;
import io.durque.RunStatus;
import io.durque.SqlEffect;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.StepStatus;
import io.durque.Submission;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.postgres.Lease;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class HistoryIT extends PostgresIT {
    private static final Duration LEASE = Duration.ofSeconds(30);

    @BeforeAll
    void createJournal() throws SQLException {
        try (var connection = dataSource.getConnection();
                var sql = connection.createStatement()) {
            sql.execute(
                    """
                    create table public.journal (
                        seq bigint generated always as identity primary key,
                        run_id uuid not null,
                        entry text not null
                    )
                    """);
        }
    }

    @Test
    void historyReconstructsPriorStatesAfterRestartAndAFinishedForkDoesNotReplayEffects()
            throws Exception {
        var workflow =
                Workflow.builder("mail", 1)
                        .step(
                                Step.named(
                                        "send",
                                        context ->
                                                StepResult.complete("sent to " + context.input())
                                                        .withEffect(
                                                                record(context.runId(), "sent"))))
                        .build();
        var engine = new Durque(dataSource, List.of(workflow));
        var id = engine.submit(new Submission("mailer", "mail", 1, "notice", "Avery"));
        var submitted = engine.find(id).orElseThrow();
        assertThat(submitted.revision()).isEqualTo(1L);
        assertThat(submitted.steps().get("send").status()).isEqualTo(StepStatus.READY);
        var lease = claim(engine);
        var sending = engine.find(id).orElseThrow();
        assertThat(sending.steps().get("send").status()).isEqualTo(StepStatus.RUNNING);
        complete(engine, lease);
        var finished = engine.find(id).orElseThrow();
        assertThat(finished.status()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(finished.steps().get("send").output()).isEqualTo("sent to Avery");

        var reopened = new Durque(dataSource, List.of(workflow));
        assertThat(reopened.history(id))
                .extracting(HistoryEntry::revision)
                .containsExactly(submitted.revision(), sending.revision(), finished.revision());
        assertThat(reopened.at(id, submitted.revision())).isEqualTo(submitted);
        assertThat(reopened.at(id, sending.revision())).isEqualTo(sending);
        assertThat(reopened.at(id, finished.revision())).isEqualTo(finished);
        assertThatThrownBy(() -> reopened.at(id, finished.revision() + 1))
                .isInstanceOf(NoSuchElementException.class);

        var copyId = reopened.fork(id, finished.revision(), "archive");
        var copy = reopened.find(copyId).orElseThrow();
        assertThat(copy.status()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(copy.steps().get("send").output()).isEqualTo("sent to Avery");
        assertThat(reopened.claim("postman", LEASE)).isEmpty();
        assertThat(journal(id)).containsExactly("sent");
        assertThat(journal(copyId)).isEmpty();
    }

    @Test
    void branchResumesTheSelectedCheckpointWithoutSharingTheLiveLeaseOrBusinessWrites()
            throws Exception {
        var workflow =
                Workflow.builder("report", 1)
                        .step(
                                Step.named(
                                        "authorize",
                                        context ->
                                                StepResult.routed(
                                                                "allow", "grant-" + context.input())
                                                        .withEffect(
                                                                record(
                                                                        context.runId(),
                                                                        "authorized"))))
                        .step(
                                Step.named("deny", context -> StepResult.complete("denied"))
                                        .when("authorize", "deny"))
                        .step(
                                Step.named(
                                                "publish",
                                                context -> {
                                                    var output =
                                                            context.outputs().get("authorize")
                                                                    + ":"
                                                                    + context.checkpoint();
                                                    return StepResult.complete(output)
                                                            .withEffect(
                                                                    record(
                                                                            context.runId(),
                                                                            output));
                                                })
                                        .when("authorize", "allow"))
                        .build();
        var engine = new Durque(dataSource, List.of(workflow));
        var id = engine.submit(new Submission("reports", "report", 1, "original", "Q1"));
        complete(engine, claim(engine));
        var source = claim(engine);
        engine.checkpoint(source, "page-1", record(id, "page-1"));
        var selected = engine.find(id).orElseThrow();
        assertThat(selected.steps().get("publish").status()).isEqualTo(StepStatus.RUNNING);
        assertThat(selected.steps().get("publish").checkpoint()).isEqualTo("page-1");
        engine.checkpoint(source, "page-2", record(id, "page-2"));
        var live = engine.find(id).orElseThrow();

        var forkId = engine.fork(id, selected.revision(), "branch");
        assertThat(forkId).isNotEqualTo(id);
        assertThat(engine.fork(id, selected.revision(), "branch")).isEqualTo(forkId);
        assertThatThrownBy(() -> engine.fork(id, live.revision(), "branch"))
                .isInstanceOf(IdempotencyConflictException.class);
        assertThatThrownBy(
                        () -> engine.submit(new Submission("reports", "report", 1, "branch", "Q1")))
                .isInstanceOf(IdempotencyConflictException.class);
        var fork = engine.find(forkId).orElseThrow();
        assertThat(fork.parentId()).isEqualTo(id);
        assertThat(fork.parentRevision()).isEqualTo(selected.revision());
        assertThat(fork.input()).isEqualTo("Q1");
        assertThat(fork.key()).isEqualTo("branch");
        assertThat(fork.steps().get("authorize").status()).isEqualTo(StepStatus.SUCCEEDED);
        assertThat(fork.steps().get("authorize").output()).isEqualTo("grant-Q1");
        assertThat(fork.steps().get("authorize").route()).isEqualTo("allow");
        assertThat(fork.steps().get("deny").status()).isEqualTo(StepStatus.SKIPPED);
        var pending = fork.steps().get("publish");
        assertThat(pending.status()).isEqualTo(StepStatus.READY);
        assertThat(pending.attempt()).isZero();
        assertThat(pending.checkpoint()).isEqualTo("page-1");
        assertThat(journal(forkId)).isEmpty();

        var branch = claim(engine);
        assertThat(branch.runId()).isEqualTo(forkId);
        assertThat(branch.attempt()).isEqualTo(1);
        assertThat(branch.fence()).isNotEqualTo(source.fence());
        complete(engine, branch);
        assertThat(engine.find(id)).contains(live);
        complete(engine, source);
        assertThat(engine.find(id).orElseThrow().status()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(engine.find(forkId).orElseThrow().status()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(journal(id))
                .containsExactly("authorized", "page-1", "page-2", "grant-Q1:page-2");
        assertThat(journal(forkId)).containsExactly("grant-Q1:page-1");
        assertThat(engine.at(id, selected.revision())).isEqualTo(selected);
        assertThat(engine.at(forkId, fork.revision())).isEqualTo(fork);
        assertThat(engine.fork(id, selected.revision(), "branch")).isEqualTo(forkId);
    }

    @ParameterizedTest
    @EnumSource(
            value = RunStatus.class,
            names = {"COMPENSATED", "COMPENSATION_FAILED"})
    void onlyTheOwnerCanUndoInheritedWorkAndFailurePathsCannotBeForked(RunStatus outcome)
            throws Exception {
        var name = "reservation-" + outcome;
        var workflow =
                Workflow.builder(name, 1)
                        .step(
                                Step.named(
                                                "hold",
                                                context ->
                                                        StepResult.complete("held")
                                                                .withEffect(
                                                                        record(
                                                                                context.runId(),
                                                                                "held")))
                                        .compensate(context ->
                                                StepResult.complete("released")
                                                        .withEffect(
                                                                record(
                                                                        context.runId(),
                                                                        "released")))
                                        .retry(1, Duration.ZERO))
                        .step(
                                Step.named("charge", context -> StepResult.complete("paid"))
                                        .after("hold")
                                        .retry(1, Duration.ZERO))
                        .build();
        var engine = new Durque(dataSource, List.of(workflow));
        var id = engine.submit(new Submission(name, name, 1, "original", "seat-7"));
        complete(engine, claim(engine));
        var charge = claim(engine);
        var forkId = engine.fork(id, engine.find(id).orElseThrow().revision(), "alternative");
        var alternative = claim(engine);
        assertThat(alternative.runId()).isEqualTo(forkId);
        assertThat(engine.fail(alternative, new IllegalStateException("declined"))).isTrue();
        assertForkRejected(engine, forkId, RunStatus.FAILED);
        assertThat(journal(forkId)).isEmpty();

        assertThat(engine.fail(charge, new IllegalStateException("declined"))).isTrue();
        assertForkRejected(engine, id, RunStatus.COMPENSATING);
        var undo = claim(engine);
        assertThat(undo.runId()).isEqualTo(id);
        assertThat(undo.compensating()).isTrue();
        if (outcome == RunStatus.COMPENSATED) {
            complete(engine, undo);
            assertThat(journal(id)).containsExactly("held", "released");
        } else {
            assertThat(engine.fail(undo, new IllegalStateException("release rejected"))).isTrue();
            assertThat(journal(id)).containsExactly("held");
        }
        assertForkRejected(engine, id, outcome);
    }

    private static void assertForkRejected(Durque engine, UUID id, RunStatus status) {
        var state = engine.find(id).orElseThrow();
        assertThat(state.status()).isEqualTo(status);
        assertThatThrownBy(() -> engine.fork(id, state.revision(), "after-" + status))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static Lease claim(Durque engine) {
        return engine.claim("history-worker", LEASE).orElseThrow();
    }

    private static void complete(Durque engine, Lease lease) throws Exception {
        assertThat(engine.complete(lease, engine.invoke(lease))).isTrue();
    }

    private static SqlEffect record(UUID id, String entry) {
        return connection -> {
            try (var insert =
                    connection.prepareStatement(
                            "insert into public.journal (run_id, entry) values (?, ?)")) {
                insert.setObject(1, id);
                insert.setString(2, entry);
                insert.executeUpdate();
            }
        };
    }

    private List<String> journal(UUID id) throws SQLException {
        try (var connection = dataSource.getConnection();
                var query =
                        connection.prepareStatement(
                                "select entry from public.journal where run_id = ? order by seq")) {
            query.setObject(1, id);
            try (var rows = query.executeQuery()) {
                var entries = new ArrayList<String>();
                while (rows.next()) {
                    entries.add(rows.getString(1));
                }
                return entries;
            }
        }
    }
}
