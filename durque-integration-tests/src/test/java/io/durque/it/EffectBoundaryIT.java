package io.durque.it;

import static io.durque.it.HistoryIT.write;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Named.named;

import io.durque.EffectException;
import io.durque.SqlEffect;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.Workflow;
import io.durque.it.HistoryIT.Fixture;
import io.durque.postgres.Lease;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.PGConnection;

class EffectBoundaryIT extends PostgresIT {
    private Fixture db;
    private Lease lease;

    @BeforeAll
    void open() {
        var post = Step.named("post", ctx -> StepResult.complete("done"));
        db = new Fixture(dataSource, List.of(Workflow.builder("invoice", 1).step(post).build()));
    }

    @BeforeEach
    void start() {
        db.reset();
        db.engine.submit(new Submission("sales", "invoice", 1, "parent", ""));
        lease = db.claim();
    }

    static Stream<Named<SqlEffect>> controls() {
        return Stream.of(
                named("autocommit", c -> c.setAutoCommit(true)),
                named("commit", Connection::commit),
                named("rollback", Connection::rollback),
                named("close", Connection::close),
                named("abort", c -> c.abort(Runnable::run)),
                named("savepoint", c -> c.setSavepoint()),
                named(
                        "caught rollback",
                        c -> assertThatThrownBy(c::rollback).isInstanceOf(SQLException.class)),
                named("driver unwrap", c -> c.unwrap(PGConnection.class)),
                named("connection unwrap", c -> c.unwrap(Connection.class).commit()),
                named("metadata", c -> c.getMetaData().getConnection().setAutoCommit(true)),
                named(
                        "statement",
                        c -> {
                            try (var sql = c.createStatement()) {
                                sql.getConnection().commit();
                            }
                        }),
                named(
                        "prepared result",
                        c -> {
                            try (var sql = c.prepareStatement("select 1");
                                    var rows = sql.executeQuery()) {
                                var statement = rows.getStatement();
                                assertThat(statement).isSameAs(sql);
                                statement.unwrap(Statement.class).getConnection().rollback();
                            }
                        }));
    }

    @ParameterizedTest
    @MethodSource("controls")
    void misusePublishesNeitherWritesNorTransitionAndLeavesTheFenceUsable(SqlEffect control) {
        var id = lease.runId();
        var before = db.view(id);
        SqlEffect invalid =
                c -> {
                    write(id, "uncommitted").apply(c);
                    control.apply(c);
                };
        assertThatThrownBy(() -> db.engine.checkpoint(lease, "page", invalid))
                .isInstanceOf(EffectException.class)
                .hasCauseInstanceOf(SQLException.class);
        assertThat(db.entries(id)).isEmpty();
        assertThat(db.view(id)).isEqualTo(before);

        // A leaked receipt would silently discard the valid retry with this same token.
        db.engine.checkpoint(lease, "page", write(id, "saved"));
        var saved = db.view(id);
        assertThat(saved.steps().get("post").checkpoint()).isEqualTo("page");
        var result = StepResult.complete("done");
        assertThatThrownBy(() -> db.engine.complete(lease, result.withEffect(invalid)))
                .isInstanceOf(EffectException.class)
                .hasCauseInstanceOf(SQLException.class);
        assertThat(db.entries(id)).containsExactly("saved");
        assertThat(db.view(id)).isEqualTo(saved);
        assertThat(db.engine.complete(lease, result.withEffect(write(id, "paid")))).isTrue();
        db.succeeded(id, "post", "done", List.of("saved", "paid"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void nestedSubmissionSharesTheOutcomeButHandlesCannotEscape(boolean fail) {
        var child = new Submission("sales", "invoice", 1, "child", "");
        var failure = new SQLException("rejected by application");
        class Submit implements SqlEffect {
            Connection borrowed;
            DatabaseMetaData metadata;
            UUID id;

            @Override
            public void apply(Connection c) throws SQLException {
                borrowed = c;
                metadata = c.getMetaData();
                assertThat(metadata.getConnection()).isSameAs(c);
                assertThat(c.isWrapperFor(PGConnection.class)).isFalse();
                assertThat(c.unwrap(Connection.class)).isSameAs(c);
                var other =
                        CompletableFuture.supplyAsync(
                                () -> catchThrowable(c::getAutoCommit), Thread::startVirtualThread);
                assertThat(other.join()).isInstanceOf(IllegalStateException.class);
                id = db.engine.submit(c, child);
                assertThat(db.engine.find(id)).isEmpty();
                if (fail) {
                    throw failure;
                }
            }
        }
        var submit = new Submit();
        var result = StepResult.complete("done").withEffect(submit);
        if (fail) {
            assertThatThrownBy(() -> db.engine.complete(lease, result))
                    .isInstanceOf(EffectException.class)
                    .hasCause(failure);
            assertThat(db.engine.find(submit.id)).isEmpty();
        } else {
            assertThat(db.engine.complete(lease, result)).isTrue();
            assertThat(db.view(submit.id).key()).isEqualTo(child.key());
        }
        assertThatThrownBy(submit.borrowed::createStatement)
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(submit.metadata::getConnection)
                .isInstanceOf(IllegalStateException.class);
    }
}
