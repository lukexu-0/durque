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
}
