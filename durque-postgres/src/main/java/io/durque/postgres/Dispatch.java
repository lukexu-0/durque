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
}
