package io.durque.postgres;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

final class Wakeups {
    private Wakeups() {}

    record Deadline(Instant at, Duration delay) {}

    static Optional<Deadline> next(Connection c, Catalog catalog) throws SQLException {
        // Keep the queue lookups ordered by the indexed timestamp. The same token gates every
        // job in a bucket, so only its first eligible job needs a refill calculation. Use exact
        // epoch microseconds: even a finite rate can put a token beyond timestamptz or Instant.
        return Db.one(
                c,
                """
                WITH moment AS MATERIALIZED (SELECT clock_timestamp() AS tick),
                supported AS NOT MATERIALIZED (
                    SELECT id, tenant FROM durque.runs
                    WHERE status IN ('RUNNING', 'COMPENSATING') AND fingerprint = ANY(?::text[])
                ), saturated AS MATERIALIZED (
                    SELECT a.tenant, min(a.expires_at) AS revisit
                    FROM durque.attempts a JOIN durque.tenants t ON t.name = a.tenant
                    WHERE a.status = 'ACTIVE' AND a.expires_at > (SELECT tick FROM moment)
                    GROUP BY a.tenant, t.max_in_flight HAVING count(*) >= t.max_in_flight
                ), jobs AS NOT MATERIALIZED (
                    SELECT r.tenant, s.bucket, coalesce(s.due_at, s.hedge_at) AS due
                    FROM durque.steps s JOIN supported r ON r.id = s.run_id
                    -- Gate admissions here, not in supported: lease expiry still needs recovery.
                    JOIN durque.tenants t ON t.name = r.tenant AND NOT t.paused
                    WHERE s.status IN ('READY', 'COMPENSATION_READY')
                       OR (s.status = 'RUNNING' AND s.hedge_at IS NOT NULL AND EXISTS (
                            SELECT FROM durque.attempts a
                            WHERE a.run_id = s.run_id AND a.step = s.name AND a.attempt = s.attempt
                              AND a.status = 'ACTIVE' AND NOT a.speculative
                              AND a.expires_at > (SELECT tick FROM moment)))
                ), eligible AS NOT MATERIALIZED (
                    SELECT bucket, due FROM jobs WHERE tenant NOT IN (SELECT tenant FROM saturated)
                ), deadlines AS (
                    (SELECT extract(epoch FROM due) * 1000000 AS at_us
                     FROM eligible WHERE bucket IS NULL ORDER BY due LIMIT 1)
                    UNION ALL
                    SELECT greatest(extract(epoch FROM head.due) * 1000000,
                        CASE WHEN b.tokens < 1 THEN extract(epoch FROM b.updated_at) * 1000000
                            + div(needed, rate) + (mod(needed, rate) <> 0)::int END)
                    FROM durque.buckets b CROSS JOIN LATERAL (
                        SELECT due FROM eligible WHERE bucket = b.name ORDER BY due LIMIT 1
                    ) head CROSS JOIN LATERAL (VALUES (
                        (1 - b.tokens::numeric) * 1000000, b.tokens_per_second::numeric
                    )) refill(needed, rate)
                    UNION ALL
                    (SELECT extract(epoch FROM a.expires_at) * 1000000
                     FROM durque.attempts a JOIN supported r ON r.id = a.run_id
                     WHERE a.status = 'ACTIVE' ORDER BY a.expires_at LIMIT 1)
                    UNION ALL
                    -- A lease for a different catalog can still be occupying the last slot.
                    SELECT extract(epoch FROM t.revisit) * 1000000 FROM saturated t
                    CROSS JOIN LATERAL (
                        SELECT FROM jobs j WHERE j.tenant = t.tenant
                          AND (j.bucket IS NULL OR EXISTS (SELECT FROM durque.buckets WHERE name = j.bucket))
                        LIMIT 1
                    ) waiting
                ), wake AS (
                    SELECT min(at_us) AS at_us FROM deadlines
                )
                SELECT tick, div(at_us, 1000000) AS seconds, mod(at_us, 1000000) AS micros
                FROM wake CROSS JOIN moment WHERE at_us < ?::numeric * 1000000
                """,
                row -> {
                    var at =
                            Instant.ofEpochSecond(
                                    row.getLong("seconds"), row.getLong("micros") * 1000);
                    var tick = Db.instant(row, "tick");
                    return new Deadline(
                            at, at.isAfter(tick) ? Duration.between(tick, at) : Duration.ZERO);
                },
                catalog.fingerprints(),
                Instant.MAX.getEpochSecond() + 1);
    }
}
