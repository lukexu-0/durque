package io.durque.postgres;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

/** A weighted deficit round over eligible queue heads. No local state survives a claim. */
final class DispatchQueue {
    static final String REFILLED =
            """
            least(b.capacity, b.tokens + greatest(0, extract(epoch FROM m.tick - b.updated_at))
                    * b.tokens_per_second)
            """;

    // Also checked in a fresh snapshot after reserving the tenant. Stop reading at the quota.
    static final String CAPACITY =
            """
            AND NOT t.paused AND NOT EXISTS (
                SELECT FROM durque.attempts a WHERE a.tenant = t.name AND a.status = 'ACTIVE'
                  AND a.expires_at > (SELECT tick FROM moment) OFFSET (t.max_in_flight - 1))
            """;

    // A locked run can be skipped. A contested turn cannot: doing so would turn a 100:1
    // schedule into 1:1 when two dispatchers repeatedly compete for the same two queues.
    private static final String HEADS =
            """
            WITH moment AS MATERIALIZED (SELECT statement_timestamp() AS tick),
            -- Bound the rotation without scanning every tenant on an empty or sparse queue.
            -- With two or more due entries this is inconclusive: retain the entire rotation.
            due AS MATERIALIZED (
                SELECT run_id FROM durque.steps
                WHERE (status IN ('READY', 'COMPENSATION_READY')
                    OR (status = 'RUNNING' AND hedge_at IS NOT NULL))
                  AND coalesce(due_at, hedge_at) <= (SELECT tick FROM moment)
                ORDER BY coalesce(due_at, hedge_at), run_id, name LIMIT 2
            ),
            candidates AS (
                SELECT t.name AS tenant, t.turn, t.xmin AS stamp, j.*
                FROM durque.tenants t CROSS JOIN LATERAL (
                    SELECT r.id, r.workflow, r.version, r.traceparent, s.name, s.cost, s.bucket,
                           s.status = 'RUNNING' AS hedge
                    FROM durque.runs r JOIN durque.steps s ON r.id = s.run_id CROSS JOIN moment m
                    WHERE r.tenant = t.name AND r.status IN ('RUNNING', 'COMPENSATING')
                      AND r.fingerprint = ANY(?::text[])
                      AND coalesce(s.due_at, s.hedge_at) <= m.tick
                      AND (s.status IN ('READY', 'COMPENSATION_READY') OR
                           (s.status = 'RUNNING' AND s.hedge_at IS NOT NULL
                            AND (r.id::text || ':' || s.name) <> ALL(?::text[]) AND EXISTS (
                                SELECT FROM durque.attempts a WHERE a.run_id = r.id AND a.step = s.name
                                  AND a.status = 'ACTIVE' AND NOT a.speculative AND a.expires_at > m.tick)))
                      AND (s.bucket IS NULL OR EXISTS (
                          SELECT FROM durque.buckets b WHERE b.name = s.bucket AND b.name <> ALL(?::text[])
                            AND (b.tokens >= 1 OR
            """
                    + REFILLED
                    + """
                                  >= 1)))
                            ORDER BY coalesce(s.due_at, s.hedge_at), s.run_id, s.name
                            LIMIT 1 FOR NO KEY UPDATE OF r, s SKIP LOCKED
                        ) j WHERE t.turn > ?
                          AND t.turn >= (SELECT CASE WHEN EXISTS (SELECT FROM due OFFSET 1) THEN 0
                              ELSE (SELECT q.turn FROM due d JOIN durque.runs x ON x.id = d.run_id
                                    JOIN durque.tenants q ON q.name = x.tenant) END)
                          -- Keep a bounded index probe per tenant: an unrestricted semijoin
                          -- can lock and sort unrelated heads before applying the page limit.
                          AND (SELECT true FROM durque.runs live WHERE live.tenant = t.name
                               AND live.status IN ('RUNNING', 'COMPENSATING') LIMIT 1)
                    """
                    + CAPACITY
                    + """
                        ORDER BY t.turn LIMIT %d
                    ), heads AS MATERIALIZED (
                        SELECT * FROM candidates ORDER BY turn LIMIT ?
                    )
                    SELECT h.*, locked.weight, coalesce(nullif(locked.deficit, 0), locked.weight) AS credit,
                           locked.xmin = h.stamp AS unchanged,
                           CASE WHEN locked.weight IS NULL THEN EXISTS (
                               SELECT FROM durque.tenants t WHERE t.name = h.tenant AND t.xmin = h.stamp
                               FOR SHARE SKIP LOCKED
                           ) ELSE locked.paused END AS bypass
                    FROM heads h LEFT JOIN LATERAL (
                        SELECT weight, deficit, paused, xmin FROM durque.tenants WHERE name = h.tenant AND turn = h.turn
                        FOR NO KEY UPDATE SKIP LOCKED
                    ) locked ON true ORDER BY h.turn
                    """;

    // The inner constant keeps PostgreSQL from planning a 10% scan of all tenants.
    // The outer limit caps turn locks at the worker's current number of free slots.
    private static final int PAGE_SIZE = 32;
    private static final String FIRST = HEADS.formatted(1);
    static final String WINDOW = HEADS.formatted(8);
    private static final String MORE = HEADS.formatted(PAGE_SIZE);

    record Job(
            String tenant,
            int weight,
            long credit,
            int cost,
            UUID runId,
            String workflow,
            int version,
            String name,
            String bucket,
            boolean hedge,
            String traceParent) {
        Job(ResultSet row) throws SQLException {
            this(
                    row.getString("tenant"),
                    row.getInt("weight"),
                    row.getLong("credit"),
                    row.getInt("cost"),
                    row.getObject("id", UUID.class),
                    row.getString("workflow"),
                    row.getInt("version"),
                    row.getString("name"),
                    row.getString("bucket"),
                    row.getBoolean("hedge"),
                    row.getString("traceparent"));
        }
    }

    static final String[] EMPTY = {};
    private String[] blockedBuckets = EMPTY;
    private String[] blockedHedges = EMPTY;
    private final List<Job> visited = new ArrayList<>(1);
    private int winner;
    private long rounds;

    void skipBucket(String name) {
        blockedBuckets = append(blockedBuckets, name);
    }

    void skipHedge(Job job) {
        blockedHedges = append(blockedHedges, job.runId + ":" + job.name);
    }

    private static String[] append(String[] values, String value) {
        var result = Arrays.copyOf(values, values.length + 1);
        result[values.length] = value;
        return result;
    }

    List<Job> next(Connection c, Catalog catalog, int capacity) throws SQLException {
        visited.clear();
        if (capacity > 1) {
            try (var query = c.prepareStatement(WINDOW)) {
                Db.bind(query, catalog.fingerprints(), blockedHedges, blockedBuckets, 0L, capacity);
                try (var rows = query.executeQuery()) {
                    if (batch(rows)) {
                        winner = 0;
                        rounds = 0;
                        return visited;
                    }
                }
            }
            // Don't make unrelated tenants wait to renew while a partial window commits.
            // Recovery committed separately; this transaction holds only speculative locks.
            c.rollback();
            visited.clear();
        }
        rounds = Long.MAX_VALUE;
        long after = 0;
        for (int limit = 1; ; limit = PAGE_SIZE) {
            try (var query = c.prepareStatement(after == 0 ? FIRST : MORE)) {
                Db.bind(query, catalog.fingerprints(), blockedHedges, blockedBuckets, after, limit);
                int scanned = 0;
                try (var rows = query.executeQuery()) {
                    while (rows.next()) {
                        after = rows.getLong("turn");
                        scanned++;
                        // SHARE succeeds against another renewal, but not against a dispatcher.
                        // The locked version can also have been paused since the heads snapshot.
                        // Neither case may earn credit, spend a token or stall another tenant.
                        if (rows.getBoolean("bypass")) {
                            continue;
                        }
                        // An unmatched lateral lock has no weight. Never fund a partial round.
                        if (rows.getInt("weight") == 0) {
                            return List.of();
                        }
                        var head = new Job(rows);
                        long needed =
                                Math.ceilDiv(Math.max(0L, head.cost - head.credit), head.weight);
                        if (needed < rounds) {
                            rounds = needed;
                            winner = visited.size();
                        }
                        visited.add(head);
                        if (needed == 0) {
                            return List.of(head);
                        }
                    }
                }
                if (scanned < limit) {
                    return visited.isEmpty() ? List.of() : List.of(visited.get(winner));
                }
            }
        }
    }

    // Each selected head exhausts its credit, so the next locked tenant really is next
    // in the serial schedule. Never skip a contested turn, a debit or a live hedge check.
    private boolean batch(ResultSet rows) throws SQLException {
        while (rows.next()) {
            if (rows.getBoolean("bypass") || rows.getInt("weight") == 0) {
                return false;
            }
            var head = new Job(rows);
            if (head.credit != head.cost || head.bucket != null || head.hedge) {
                return false;
            }
            visited.add(head);
        }
        return true;
    }

    /**
     * Skip whole unfunded rounds, rotate preceding peers in order, and return the winner's balance.
     */
    long settlePeers(Connection c) throws SQLException {
        if (visited.size() > 1) {
            try (var update =
                    c.prepareStatement(
                            """
                            UPDATE durque.tenants SET deficit = ?,
                                turn = CASE WHEN ? THEN nextval('durque.turns') ELSE turn END
                            WHERE name = ?
                            """)) {
                for (int i = 0; i < visited.size(); i++) {
                    if (i == winner) {
                        continue;
                    }
                    Job peer = visited.get(i);
                    long visits = i < winner ? rounds + 1 : rounds;
                    Db.bind(update, peer.credit + visits * peer.weight, i < winner, peer.tenant);
                    update.addBatch();
                }
                update.executeBatch();
            }
        }
        Job head = visited.get(winner);
        return head.credit + rounds * head.weight - head.cost;
    }
}
