package io.durque.postgres;

import io.durque.BucketPolicy;
import io.durque.TenantPolicy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

final class Dispatch {
    private Dispatch() {}

    static void tenant(Connection c, String name, TenantPolicy policy) throws SQLException {
        Db.update(
                c,
                """
                INSERT INTO durque.tenants AS t (name, weight, max_in_flight) VALUES (?, ?, ?)
                ON CONFLICT (name) DO UPDATE SET
                    deficit = CASE WHEN t.weight = excluded.weight THEN t.deficit ELSE 0 END,
                    weight = excluded.weight, max_in_flight = excluded.max_in_flight
                """,
                name,
                policy.weight(),
                policy.maxInFlight());
    }

    static void bucket(Connection c, String name, BucketPolicy policy) throws SQLException {
        // Settle elapsed time at the previous rate and capacity. Reapplying configuration
        // (for example, at JVM startup) must not be a way to bypass the shared budget.
        Db.update(
                c,
                """
                INSERT INTO durque.buckets AS b (name, capacity, tokens_per_second, tokens, updated_at)
                VALUES (?, ?, ?, ?, clock_timestamp())
                ON CONFLICT (name) DO UPDATE SET
                    tokens = least(excluded.capacity, b.capacity, b.tokens::numeric +
                        greatest(0, extract(epoch FROM excluded.updated_at - b.updated_at))
                        * b.tokens_per_second::numeric),
                    updated_at = greatest(b.updated_at, excluded.updated_at),
                    capacity = excluded.capacity, tokens_per_second = excluded.tokens_per_second
                """,
                name,
                policy.capacity(),
                policy.tokensPerSecond(),
                policy.capacity());
    }

    private record Reservation(double remaining, Instant measuredAt) {}

    private static Optional<Reservation> reserve(Connection c, String name) throws SQLException {
        // Lock before measuring elapsed time. The earlier queue predicate is only a hint:
        // a competing dispatcher may have used the last token in the meantime.
        return Db.one(
                c,
                """
                WITH locked AS MATERIALIZED (
                    SELECT * FROM durque.buckets WHERE name = ? FOR UPDATE SKIP LOCKED
                ), balance AS MATERIALIZED (
                    SELECT m.tick AS measured_at,
                """
                        + DispatchQueue.REFILLED
                        + """
                                   AS available
                            FROM locked b CROSS JOIN LATERAL (SELECT greatest(b.updated_at, clock_timestamp()) AS tick) m
                        )
                        SELECT available - 1 AS remaining, measured_at FROM balance WHERE available >= 1
                        """,
                rs -> new Reservation(rs.getDouble("remaining"), Db.instant(rs, "measured_at")),
                name);
    }

    static boolean heartbeat(Connection c, Lease lease, Duration duration) throws SQLException {
        // Measure time after locking: an UPDATE predicate alone could pass, then wait on a
        // checkpoint until after the lease had expired without the attempt row changing.
        return Db.update(
                        c,
                        """
                        WITH owned AS MATERIALIZED (
                            SELECT fence, expires_at FROM durque.attempts
                            WHERE fence = ? AND worker = ? AND run_id = ? AND step = ? AND attempt = ?
                              AND speculative = ? AND compensating = ? AND status = 'ACTIVE'
                            FOR UPDATE
                        ), pulse AS MATERIALIZED (
                            SELECT fence, expires_at, clock_timestamp() AS tick FROM owned
                        )
                        UPDATE durque.attempts a SET
                            expires_at = greatest(p.expires_at, p.tick + ? * interval '1 millisecond')
                        FROM pulse p WHERE a.fence = p.fence AND p.expires_at > p.tick
                        """,
                        lease.fence(),
                        lease.worker(),
                        lease.runId(),
                        lease.step(),
                        lease.attempt(),
                        lease.speculative(),
                        lease.compensating(),
                        duration.toMillis())
                == 1;
    }
}
