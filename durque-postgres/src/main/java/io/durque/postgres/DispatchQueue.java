package io.durque.postgres;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** One poll of the queues this worker can serve. Tenant rows serialize quota checks and turns. */
final class DispatchQueue {
    private static final String CLOCK =
            """
            WITH moment AS MATERIALIZED (SELECT clock_timestamp() AS tick)
            """;

    static final String REFILLED =
            """
            least(b.capacity, b.tokens::numeric + greatest(0, extract(epoch FROM m.tick - b.updated_at))
                    * b.tokens_per_second::numeric)
            """;

    // Fingerprints include workflow name and version as well as graph and handler revision.
    // Use the catalog's immutable array directly; no SQL generation on the polling path.
    private static final String READY =
            """
            FROM durque.runs r
            JOIN durque.steps s ON s.run_id = r.id
            CROSS JOIN moment m
            WHERE r.status IN ('RUNNING', 'COMPENSATING')
              AND r.fingerprint = ANY(?::text[])
              AND coalesce(s.due_at, s.hedge_at) <= m.tick
              AND (s.status IN ('READY', 'COMPENSATION_READY')
                OR (s.status = 'RUNNING' AND s.hedge_at IS NOT NULL AND EXISTS (
                    SELECT FROM durque.attempts a
                    WHERE a.run_id = r.id AND a.step = s.name AND a.attempt = s.attempt
                      AND a.status = 'ACTIVE' AND a.expires_at > m.tick)))
              AND (s.bucket IS NULL OR EXISTS (
                SELECT FROM durque.buckets b
                WHERE b.name = s.bucket AND b.name <> ALL(?::text[])
                  AND (b.tokens >= 1 OR
            """
                    + REFILLED
                    + """
                          >= 1)))
                      AND (s.status <> 'RUNNING' OR (r.id::text || ':' || s.name) <> ALL(?::text[]))
                    """;

    // Offset stops at the limit even after the administrator has lowered a tenant's quota.
    private static final String QUOTA =
            """
            AND NOT EXISTS (
                SELECT FROM durque.attempts a JOIN durque.runs active ON active.id = a.run_id
                WHERE active.tenant = t.name AND a.status = 'ACTIVE'
                  AND a.expires_at > (SELECT tick FROM moment)
                OFFSET (t.max_in_flight - 1))
            """;

    // Pick the fair prefix BEFORE trying row locks. SKIP LOCKED alone would turn a 100:1
    // schedule into 1:1 if two dispatchers repeatedly raced for the same two tenants.
    private static final String NEXT_TENANTS =
            CLOCK
                    + """
                    , priority AS MATERIALIZED (
                        SELECT t.name, t.turn FROM durque.tenants t
                        WHERE t.turn > ? AND EXISTS (SELECT 1
                    """
                    + READY
                    + " AND r.tenant = t.name) "
                    + QUOTA
                    + """
                        ORDER BY t.turn LIMIT ?
                    )
                    SELECT p.name, p.turn, owned.turn IS DISTINCT FROM p.turn AS busy
                    FROM priority p LEFT JOIN LATERAL (
                        SELECT t.turn FROM durque.tenants t WHERE t.name = p.name
                        FOR NO KEY UPDATE OF t SKIP LOCKED
                    ) owned ON true
                    ORDER BY p.turn
                    """;

    // Recheck quotas and readiness in a fresh READ COMMITTED snapshot after taking the tenant
    // locks. A busy individual run, unlike a busy scheduler turn, can safely be skipped.
    private static final String NEXT_JOBS =
            CLOCK
                    + """
                    SELECT t.name AS tenant, t.weight, t.deficit, job.*
                    FROM durque.tenants t CROSS JOIN LATERAL (
                        SELECT r.id, r.workflow, r.version, r.traceparent, s.name, s.cost, s.bucket,
                               s.status = 'RUNNING' AS hedge
                    """
                    + READY
                    + """
                        AND r.tenant = t.name
                        ORDER BY coalesce(s.due_at, s.hedge_at), s.run_id, s.name
                        LIMIT 1 FOR NO KEY UPDATE OF r, s SKIP LOCKED
                    ) job
                    WHERE t.name = ANY (?::text[])
                    """
                    + QUOTA
                    + " ORDER BY t.turn";

    private static final String[] EMPTY = {};
    private final String[] fingerprints;
    private String[] blockedBuckets = EMPTY;
    private String[] blockedHedges = EMPTY;

    DispatchQueue(Catalog catalog) {
        fingerprints = catalog.fingerprints();
    }

    void skipBucket(String name) {
        blockedBuckets = append(blockedBuckets, name);
    }

    void skipHedge(Job job) {
        blockedHedges = append(blockedHedges, job.runId + ":" + job.name);
    }

    private static String[] append(String[] excluded, String value) {
        var result = Arrays.copyOf(excluded, excluded.length + 1);
        result[excluded.length] = value;
        return result;
    }

    record Job(
            UUID runId,
            String workflow,
            int version,
            String name,
            int cost,
            String bucket,
            boolean hedge,
            String traceParent) {}

    private record Candidate(String name, long turn, boolean busy) {}

    private record Tenant(String name, int weight, long deficit) {
        // Zero means a fresh visit. Positive credit is still spendable on this turn.
        long credit() {
            return deficit == 0 ? weight : deficit;
        }
    }

    private record Head(Tenant tenant, Job job) {
        long roundsNeeded() {
            return Math.ceilDiv(Math.max(0L, job.cost - tenant.credit()), tenant.weight);
        }
    }

    /**
     * A round stops at the first affordable head; only a completely unfunded round visits every
     * tenant.
     */
    static final class Round {
        private final List<Head> visited = new ArrayList<>();
        private int winner;
        private long rounds = Long.MAX_VALUE;

        private boolean offer(Head head) {
            long needed = head.roundsNeeded();
            if (needed < rounds) {
                rounds = needed;
                winner = visited.size();
            }
            visited.add(head);
            return needed == 0;
        }

        Job job() {
            return visited.get(winner).job;
        }

        void settle(Connection c) throws SQLException {
            // Jump whole empty rounds without repeated SQL scans. Every queue gets a quantum
            // per round. Those visited before the winner rotate once more, in visit order.
            // The batch preserves sequence allocation order without a network trip per tenant.
            try (var update =
                    c.prepareStatement(
                            """
                            UPDATE durque.tenants SET deficit = ?,
                                turn = CASE WHEN ? THEN nextval('durque.turns') ELSE turn END
                            WHERE name = ?
                            """)) {
                for (int i = 0; i < visited.size(); i++) {
                    Head head = visited.get(i);
                    Tenant tenant = head.tenant;
                    long credit = tenant.credit() + rounds * tenant.weight;
                    if (i < winner) {
                        credit += tenant.weight;
                    } else if (i == winner) {
                        credit -= head.job.cost;
                    }
                    Db.bind(update, credit, i < winner || credit == 0, tenant.name);
                    update.addBatch();
                }
                update.executeBatch();
            }
        }
    }

    Optional<Round> next(Connection c) throws SQLException {
        Round round = new Round();
        long after = 0;
        // Unit-cost queues normally need just one head. Fetch additional heads in bounded
        // batches only when the leader is unfunded or all of its runs are locked.
        int batchSize = 1;
        while (true) {
            var candidates =
                    Db.list(
                            c,
                            NEXT_TENANTS,
                            row ->
                                    new Candidate(
                                            row.getString("name"),
                                            row.getLong("turn"),
                                            row.getBoolean("busy")),
                            after,
                            fingerprints,
                            blockedBuckets,
                            blockedHedges,
                            batchSize);
            if (candidates.isEmpty()) {
                break;
            }
            int available = 0;
            while (available < candidates.size() && !candidates.get(available).busy) {
                available++;
            }
            if (available == 0) {
                return Optional.empty();
            }
            var names = new String[available];
            for (int i = 0; i < available; i++) {
                names[i] = candidates.get(i).name;
            }
            var heads =
                    Db.list(
                            c,
                            NEXT_JOBS,
                            row ->
                                    new Head(
                                            new Tenant(
                                                    row.getString("tenant"),
                                                    row.getInt("weight"),
                                                    row.getLong("deficit")),
                                            new Job(
                                                    row.getObject("id", UUID.class),
                                                    row.getString("workflow"),
                                                    row.getInt("version"),
                                                    row.getString("name"),
                                                    row.getInt("cost"),
                                                    row.getString("bucket"),
                                                    row.getBoolean("hedge"),
                                                    row.getString("traceparent"))),
                            fingerprints,
                            blockedBuckets,
                            blockedHedges,
                            names);
            for (var head : heads) {
                if (round.offer(head)) {
                    return Optional.of(round);
                }
            }
            if (available < candidates.size()) {
                // A concurrent reservation could still win. Do not fund an incomplete round.
                return Optional.empty();
            }
            if (available < batchSize) {
                break;
            }
            after = candidates.getLast().turn;
            batchSize = 32;
        }
        return round.visited.isEmpty() ? Optional.empty() : Optional.of(round);
    }
}
