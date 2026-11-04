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
