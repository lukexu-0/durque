package io.durque.postgres;

import io.durque.HistoryEntry;
import io.durque.RunStatus;
import io.durque.RunView;
import io.durque.StepStatus;
import io.durque.StepView;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;

/** A revision is a run header and the deltas of all affected steps, never a partial transition. */
final class Runs {
    private Runs() {}

    static Optional<RunView> find(Connection c, UUID id) throws SQLException {
        return Db.one(c, "SELECT * FROM durque.runs WHERE id = ?", row -> view(c, row), id);
    }

    static RunView at(Connection c, UUID id, long revision) throws SQLException {
        return Db.one(
                        c,
                        """
                        SELECT r.id, r.tenant, r.workflow, r.version, r.request_key, r.input, r.parent_id,
                               r.parent_revision, r.created_at, h.revision, h.status, h.at AS updated_at
                        FROM durque.history h JOIN durque.runs r ON r.id = h.run_id
                        WHERE h.run_id = ? AND h.revision = ?
                        """,
                        row -> view(c, row),
                        id,
                        revision)
                .orElseThrow(() ->
                        new NoSuchElementException("Unknown revision: " + id + "@" + revision));
    }

    static List<HistoryEntry> history(Connection c, UUID id) throws SQLException {
        var entries =
                Db.list(
                        c,
                        """
                        SELECT revision, at, event, step, detail FROM durque.history
                        WHERE run_id = ? ORDER BY revision
                        """,
                        row ->
                                new HistoryEntry(
                                        row.getLong("revision"),
                                        Db.instant(row, "at"),
                                        row.getString("event"),
                                        row.getString("step"),
                                        row.getString("detail")),
                        id);
        if (entries.isEmpty()) {
            throw new NoSuchElementException("Unknown run: " + id);
        }
        return entries;
    }

    private static RunView view(Connection c, ResultSet header) throws SQLException {
        UUID id = header.getObject("id", UUID.class);
        long revision = header.getLong("revision");
        // Bound the second query by the immutable header revision even under READ COMMITTED.
        var steps = new HashMap<String, StepView>();
        try (var query =
                c.prepareStatement(
                        """
                        SELECT s.name, h.*
                        FROM durque.steps s
                        CROSS JOIN LATERAL (
                            SELECT status, attempt, output, route, checkpoint, error, due_at
                            FROM durque.step_history
                            WHERE run_id = s.run_id AND name = s.name AND revision <= ?
                            ORDER BY revision DESC LIMIT 1
                        ) h
                        WHERE s.run_id = ?
                        """)) {
            Db.bind(query, revision, id);
            try (var row = query.executeQuery()) {
                while (row.next()) {
                    String name = row.getString("name");
                    steps.put(
                            name,
                            new StepView(
                                    name,
                                    StepStatus.valueOf(row.getString("status")),
                                    row.getInt("attempt"),
                                    row.getString("output"),
                                    row.getString("route"),
                                    row.getString("checkpoint"),
                                    row.getString("error"),
                                    Db.instant(row, "due_at")));
                }
            }
        }
        return new RunView(
                id,
                header.getString("tenant"),
                header.getString("workflow"),
                header.getInt("version"),
                header.getString("request_key"),
                header.getString("input"),
                RunStatus.valueOf(header.getString("status")),
                revision,
                header.getObject("parent_id", UUID.class),
                header.getObject("parent_revision", Long.class),
                Db.instant(header, "created_at"),
                Db.instant(header, "updated_at"),
                steps);
    }

    /**
     * The planner only needs branch labels, attempt counts and status, not potentially large
     * payloads.
     */
    static Map<String, StepView> states(Connection c, UUID id) throws SQLException {
        var steps = new HashMap<String, StepView>();
        try (var query =
                c.prepareStatement(
                        "SELECT name, status, attempt, route FROM durque.steps WHERE run_id = ?")) {
            query.setObject(1, id);
            try (var row = query.executeQuery()) {
                while (row.next()) {
                    String name = row.getString(1);
                    steps.put(
                            name,
                            new StepView(
                                    name,
                                    StepStatus.valueOf(row.getString(2)),
                                    row.getInt(3),
                                    null,
                                    row.getString(4),
                                    null,
                                    null,
                                    null));
                }
            }
        }
        return steps;
    }

    static void record(Connection c, UUID id, String event, String step, String detail)
            throws SQLException {
        record(c, id, event, step, detail, List.of());
    }

    static void record(
            Connection c,
            UUID id,
            String event,
            String step,
            String detail,
            Collection<String> changed)
            throws SQLException {
        // Creation/fork records every node. Other events touch the subject plus the planner's
        // delta.
        String filter = step == null ? "" : " WHERE s.name = ? OR s.name = ANY (?::text[])";
        try (var query =
                c.prepareStatement(
                        """
                        WITH bumped AS (
                            UPDATE durque.runs SET revision = revision + 1, updated_at = clock_timestamp()
                            WHERE id = ? RETURNING id, revision, updated_at, status
                        ), header AS (
                            INSERT INTO durque.history (run_id, revision, at, status, event, step, detail)
                            SELECT id, revision, updated_at, status, ?, ?, ? FROM bumped RETURNING run_id, revision
                        )
                        INSERT INTO durque.step_history
                            (run_id, name, revision, status, attempt, output, route, checkpoint, error, due_at)
                        SELECT s.run_id, s.name, h.revision, s.status, s.attempt, s.output, s.route,
                               s.checkpoint, s.error, s.due_at
                        FROM durque.steps s JOIN header h ON h.run_id = s.run_id
                        """
                                + filter)) {
            Db.bind(query, id, event, step, detail);
            if (step != null) {
                query.setString(5, step);
                query.setObject(6, changed.toArray(String[]::new));
            }
            query.executeUpdate();
        }
    }
}
