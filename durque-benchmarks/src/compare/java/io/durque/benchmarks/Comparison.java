package io.durque.benchmarks;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/** Measure from before submission through observation of a committed result on another session. */
public final class Comparison {
    private static final int WINDOW = 16;
    private static final int WARMUP = 1000;

    private Comparison() {}

    public static void main(String[] args) throws Exception {
        String name = args[0];
        int samples = Integer.parseInt(args[1]);
        int steps = Integer.parseInt(args[2]);
        if (samples < 1 || (steps != 1 && steps != 3)) {
            throw new IllegalArgumentException("Expected positive runs and 1 or 3 steps");
        }
        var config = new HikariConfig();
        config.setJdbcUrl(System.getenv("DURQUE_TEST_URL"));
        config.setUsername(System.getenv("DURQUE_TEST_USER"));
        config.setPassword(System.getenv("DURQUE_TEST_PASSWORD"));
        config.setMaximumPoolSize(20);
        try (var db = new HikariDataSource(config);
                var observer = db.getConnection();
                var engine = open(name, db, steps);
                var query = observer.prepareStatement(engine.completions())) {
            String version = requireDurable(observer);
            query.setQueryTimeout(10);
            measure(engine, query, "warm-", new long[WARMUP]);
            var latency = new long[samples];
            long elapsed = measure(engine, query, "sample-", latency);
            engine.verify(WARMUP + samples);
            Arrays.sort(latency);
            System.out.printf(
                    Locale.ROOT,
                    "engine=%s postgres=%s steps=%d window=%d warmup=%d runs=%d runs/s=%.1f p50_ms=%.3f p99_ms=%.3f%n",
                    name,
                    version,
                    steps,
                    WINDOW,
                    WARMUP,
                    samples,
                    samples * 1e9 / elapsed,
                    latency[(samples - 1) / 2] / 1e6,
                    latency[samples - 1 - samples / 100] / 1e6);
        }
    }

    private static Contender open(String name, HikariDataSource db, int steps) throws Exception {
        return switch (name) {
            case "durque", "durque-local" ->
                    new DurqueContender(db, steps, WINDOW, name.equals("durque-local"));
            case "dbos", "dbos-queue" ->
                    new DbosContender(db, steps, WINDOW, name.equals("dbos-queue"));
            case "raw" -> new RawQueueContender(db, steps, WINDOW);
            default -> throw new IllegalArgumentException("Unknown engine: " + name);
        };
    }

    private static String requireDurable(Connection c) throws SQLException {
        try (var sql = c.createStatement();
                var row =
                        sql.executeQuery(
                                """
                                SELECT split_part(current_setting('server_version'), ' ', 1)
                                WHERE current_setting('fsync') = 'on' AND current_setting('synchronous_commit') = 'on'
                                  AND current_setting('full_page_writes') = 'on'
                                """)) {
            if (!row.next()) {
                throw new IllegalStateException("PostgreSQL durability is disabled");
            }
            return row.getString(1);
        }
    }

    private static long measure(
            Contender engine, PreparedStatement query, String prefix, long[] latency)
            throws Exception {
        var pending = new ConcurrentHashMap<String, Long>(WINDOW);
        var slots = new Semaphore(WINDOW);
        // Don't block the observer on a slow submission, or time submission acknowledgements as
        // results.
        try (var executor = Executors.newSingleThreadExecutor()) {
            long start = System.nanoTime();
            var producer =
                    executor.submit(() -> {
                        for (int i = 0; i < latency.length; i++) {
                            slots.acquire();
                            String key = prefix + i;
                            long begin = System.nanoTime();
                            pending.put(engine.submit(key), begin);
                        }
                        return null;
                    });
            try {
                long seen = start;
                for (int n = 0; n < latency.length; ) {
                    LockSupport.parkNanos(250_000);
                    if (producer.isDone()) {
                        producer.get();
                    }
                    if (System.nanoTime() - seen > TimeUnit.SECONDS.toNanos(30)) {
                        throw new IllegalStateException(
                                "Stalled at " + n + ": " + pending.keySet());
                    }
                    if (pending.isEmpty()) {
                        continue;
                    }
                    query.setObject(1, pending.keySet().toArray(String[]::new));
                    try (var rows = query.executeQuery()) {
                        long now = System.nanoTime();
                        while (rows.next()) {
                            String id = rows.getString(1);
                            if (!rows.getBoolean(2)) {
                                throw new IllegalStateException("Failed run: " + id);
                            }
                            latency[n++] = now - pending.remove(id);
                            seen = now;
                            slots.release();
                        }
                    }
                }
                producer.get();
                return seen - start;
            } finally {
                producer.cancel(true);
            }
        }
    }

    static String step(String input, int index) {
        return input + ":" + index;
    }

    static String expected(String key, int steps) {
        String value = key;
        for (int i = 0; i < steps; i++) {
            value = step(value, i);
        }
        return value;
    }
}
