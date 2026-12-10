package io.durque.postgres;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;

/**
 * Database-wide backlog and physical leases at one instant. Pausing a tenant hides its ready steps,
 * not its outstanding attempts. Expired counts leases still awaiting reconciliation.
 */
public record QueueSnapshot(
        long due, long delayed, long active, long expired, Duration oldestDueAge) {
    static QueueSnapshot read(Connection c) throws SQLException {
        return Db.query(
                c,
                """
                WITH ready AS (
                    SELECT count(*) FILTER (WHERE s.due_at <= statement_timestamp()) AS due,
                           count(*) FILTER (WHERE s.due_at > statement_timestamp()) AS delayed,
                           min(s.due_at) AS oldest
                    FROM durque.steps s JOIN durque.runs r ON r.id = s.run_id
                    JOIN durque.tenants t ON t.name = r.tenant
                    WHERE s.status IN ('READY', 'COMPENSATION_READY')
                      AND r.status IN ('RUNNING', 'COMPENSATING') AND NOT t.paused
                ), leases AS (
                    SELECT count(*) FILTER (WHERE expires_at > statement_timestamp()) AS active,
                           count(*) FILTER (WHERE expires_at <= statement_timestamp()) AS expired
                    FROM durque.attempts WHERE status = 'ACTIVE'
                )
                SELECT ready.*, leases.*, statement_timestamp() AS tick
                FROM ready CROSS JOIN leases
                """,
                row -> {
                    row.next();
                    long due = row.getLong("due");
                    return new QueueSnapshot(
                            due,
                            row.getLong("delayed"),
                            row.getLong("active"),
                            row.getLong("expired"),
                            due == 0
                                    ? Duration.ZERO
                                    : Duration.between(
                                            Db.instant(row, "oldest"), Db.instant(row, "tick")));
                });
    }
}
