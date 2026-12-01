package io.durque.postgres;

import io.durque.HistoryEntry;
import io.durque.Planner;
import io.durque.RunStatus;
import io.durque.RunView;
import io.durque.StepStatus;
import io.durque.StepView;
import io.durque.Workflow;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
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
        var steps =
                Db.query(
                        c,
                        """
                        SELECT s.name, h.* FROM durque.steps s
                        CROSS JOIN LATERAL (
                            SELECT status, attempt, route, output, checkpoint, error, due_at
                            FROM durque.step_history
                            WHERE run_id = s.run_id AND name = s.name AND revision <= ?
                            ORDER BY revision DESC LIMIT 1
                        ) h
                        WHERE s.run_id = ?
                        """,
                        rows -> steps(rows, true),
                        revision,
                        id);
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

    /** Planner snapshots omit payloads, checkpoints, errors and deadlines. */
    static Map<String, StepView> states(ResultSet rows) throws SQLException {
        return steps(rows, false);
    }

    private static Map<String, StepView> steps(ResultSet rows, boolean full) throws SQLException {
        var steps = new HashMap<String, StepView>();
        while (rows.next()) {
            String name = rows.getString(1);
            steps.put(
                    name,
                    new StepView(
                            name,
                            StepStatus.valueOf(rows.getString(2)),
                            rows.getInt(3),
                            full ? rows.getString(5) : null,
                            rows.getString(4),
                            full ? rows.getString(6) : null,
                            full ? rows.getString(7) : null,
                            full ? Db.instant(rows, "due_at") : null));
        }
        return steps;
    }

    private static final String REVISION =
            """
            WITH bumped AS (
                UPDATE durque.runs SET status = coalesce(?::text, status),
                    revision = revision + 1, updated_at = clock_timestamp()
                WHERE id = ? RETURNING id, revision, updated_at, status
            ), header AS (
                INSERT INTO durque.history (run_id, revision, at, status, event, step, detail)
                SELECT id, revision, updated_at, status, ?, ?, ? FROM bumped
                RETURNING run_id, revision, step
            )
            """;

    // Creation/fork records every node. Other events record the subject plus any planner delta.
    private static final String HISTORY =
            """
            INSERT INTO durque.step_history
                (run_id, name, revision, status, attempt, output, route, checkpoint, error, due_at)
            SELECT s.run_id, s.name, h.revision, s.status, s.attempt, s.output, s.route,
                   s.checkpoint, s.error, s.due_at
            FROM durque.steps s JOIN header h ON h.run_id = s.run_id
            WHERE h.step IS NULL OR s.name = h.step
            """;

    static void record(Connection c, UUID id, String event, String step, String detail)
            throws SQLException {
        Db.update(c, REVISION + HISTORY, null, id, event, step, detail);
    }

    static void record(
            Connection c,
            Workflow workflow,
            Lease lease,
            String event,
            String detail,
            Planner.Plan plan)
            throws SQLException {
        int count = plan.changes().size();
        if (count == 0) {
            Db.update(
                    c,
                    REVISION + HISTORY,
                    plan.status(),
                    lease.runId(),
                    event,
                    lease.step(),
                    detail);
            return;
        }
        var names = new String[count];
        var statuses = new String[count];
        var delays = new long[count];
        int i = 0;
        for (var change : plan.changes().entrySet()) {
            names[i] = change.getKey();
            statuses[i] = change.getValue().name();
            if (change.getValue() == StepStatus.READY) {
                delays[i] = workflow.step(change.getKey()).delay().toMillis();
            }
            i++;
        }
        // The planner never changes the finished subject. Read its committed-to-this-transaction
        // state normally, but source all same-statement changes from UPDATE ... RETURNING.
        Db.update(
                c,
                REVISION
                        + """
                        , delta AS (
                            UPDATE durque.steps s SET status = d.status, hedge_at = NULL,
                                due_at = CASE WHEN d.status IN ('READY', 'COMPENSATION_READY')
                                    THEN clock_timestamp() + d.delay * interval '1 millisecond' END,
                                attempt = CASE WHEN d.status = 'COMPENSATION_READY' THEN 0 ELSE s.attempt END,
                                checkpoint = CASE WHEN d.status = 'COMPENSATION_READY' THEN NULL ELSE s.checkpoint END
                            FROM header h, unnest(?::text[], ?::text[], ?::bigint[]) AS d(name, status, delay)
                            WHERE s.run_id = h.run_id AND s.name = d.name
                            RETURNING s.run_id, s.name, h.revision, s.status, s.attempt, s.output, s.route,
                                      s.checkpoint, s.error, s.due_at
                        )
                        """
                        + HISTORY
                        + " UNION ALL TABLE delta",
                plan.status(),
                lease.runId(),
                event,
                lease.step(),
                detail,
                names,
                statuses,
                delays);
    }
}
