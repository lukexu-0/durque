package io.durque.benchmarks;

import com.zaxxer.hikari.HikariDataSource;
import java.sql.SQLException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** One logged row per job. The row lock covers the Java work; only the latest output survives. */
final class RawQueueContender implements Contender {
    private final HikariDataSource db;
    private final int steps;
    private final int concurrency;
    private final ExecutorService consumers = Executors.newVirtualThreadPerTaskExecutor();
    private final Semaphore ready = new Semaphore(0);
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final Thread driver = Thread.currentThread();

    RawQueueContender(HikariDataSource db, int steps, int concurrency) throws SQLException {
        this.db = db;
        this.steps = steps;
        this.concurrency = concurrency;
        try (var c = db.getConnection();
                var sql = c.createStatement()) {
            sql.execute(
                    """
                    CREATE TABLE raw_jobs (
                        id text PRIMARY KEY,
                        value text NOT NULL,
                        completed integer NOT NULL DEFAULT 0,
                        ready_at timestamptz DEFAULT clock_timestamp()
                    )
                    """);
            sql.execute("CREATE INDEX raw_ready ON raw_jobs (ready_at) WHERE ready_at IS NOT NULL");
        }
        for (int i = 0; i < concurrency; i++) {
            boolean poller = i == 0;
            consumers.execute(() -> consume(poller));
        }
    }

    @Override
    public String submit(String key) throws SQLException {
        checkWorkers();
        try (var c = db.getConnection();
                var insert = c.prepareStatement("INSERT INTO raw_jobs (id, value) VALUES (?, ?)")) {
            insert.setString(1, key);
            insert.setString(2, key);
            insert.executeUpdate();
        }
        ready.release();
        return key;
    }

    private void consume(boolean poller) {
        try (var c = db.getConnection();
                var claim =
                        c.prepareStatement(
                                """
                                SELECT id, value, completed FROM raw_jobs
                                WHERE ready_at IS NOT NULL ORDER BY ready_at
                                LIMIT 1 FOR UPDATE SKIP LOCKED
                                """);
                var advance =
                        c.prepareStatement(
                                """
                                UPDATE raw_jobs SET value = ?, completed = completed + 1,
                                    ready_at = CASE WHEN ? THEN clock_timestamp() END
                                WHERE id = ?
                                """)) {
            c.setAutoCommit(false);
            while (!consumers.isShutdown() && failure.get() == null) {
                // One fallback poll for the whole pool. Hints never assign a job or carry data.
                if (poller) {
                    ready.tryAcquire(1, TimeUnit.MILLISECONDS);
                } else {
                    ready.acquire();
                }
                if (consumers.isShutdown()) {
                    break;
                }
                boolean requeue = false;
                try (var row = claim.executeQuery()) {
                    if (row.next()) {
                        int index = row.getInt(3);
                        requeue = index + 1 < steps;
                        advance.setString(1, Comparison.step(row.getString(2), index));
                        advance.setBoolean(2, requeue);
                        advance.setString(3, row.getString(1));
                        if (advance.executeUpdate() != 1) {
                            throw new IllegalStateException("Lost locked job " + row.getString(1));
                        }
                    }
                }
                c.commit();
                if (requeue) {
                    ready.release();
                }
            }
        } catch (Throwable cause) {
            // Hikari rolls back any uncommitted claim when the connection returns to the pool.
            if (failure.compareAndSet(null, cause) && !consumers.isShutdown()) {
                driver.interrupt();
            }
        }
    }

    private void checkWorkers() {
        var cause = failure.get();
        if (cause != null) {
            throw new IllegalStateException("Raw queue consumer failed", cause);
        }
    }

    @Override
    public String completions() {
        // There is no dead-letter state: any consumer error aborts the benchmark.
        return "SELECT id, true FROM raw_jobs WHERE id = ANY(?) AND ready_at IS NULL";
    }

    @Override
    public void verify(int submitted) throws SQLException {
        checkWorkers();
        try (var c = db.getConnection();
                var sql = c.createStatement();
                var rows =
                        sql.executeQuery(
                                "SELECT id, value, completed, ready_at IS NULL FROM raw_jobs")) {
            int checked = 0;
            while (rows.next()) {
                String key = rows.getString(1);
                if (!rows.getBoolean(4)
                        || rows.getInt(3) != steps
                        || !Comparison.expected(key, steps).equals(rows.getString(2))) {
                    throw new IllegalStateException("Invalid raw queue result for " + key);
                }
                checked++;
            }
            if (checked != submitted) {
                throw new IllegalStateException("Unexpected raw queue job count: " + checked);
            }
        }
    }

    @Override
    public void close() {
        consumers.shutdown();
        ready.release(concurrency);
        try {
            if (!consumers.awaitTermination(5, TimeUnit.SECONDS)) {
                consumers.shutdownNow();
                throw new IllegalStateException("Raw queue consumers did not stop");
            }
        } catch (InterruptedException interrupted) {
            consumers.shutdownNow();
            Thread.currentThread().interrupt();
            checkWorkers();
            throw new IllegalStateException("Interrupted stopping raw queue", interrupted);
        }
        checkWorkers();
    }
}
