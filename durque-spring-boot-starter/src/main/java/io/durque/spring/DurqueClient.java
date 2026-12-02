package io.durque.spring;

import static org.springframework.transaction.support.TransactionSynchronizationManager.getResource;
import static org.springframework.transaction.support.TransactionSynchronizationManager.getResourceMap;
import static org.springframework.transaction.support.TransactionSynchronizationManager.isActualTransactionActive;
import static org.springframework.transaction.support.TransactionSynchronizationManager.isSynchronizationActive;

import io.durque.Submission;
import io.durque.postgres.Durque;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import java.io.Serial;
import java.sql.Connection;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.jdbc.datasource.ConnectionHolder;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

/** Submits work atomically with the host application's Spring JDBC transaction. */
public final class DurqueClient {
    private final Durque engine;
    private final JdbcTransactions transactions;
    private final ObservationRegistry observations;

    public DurqueClient(Durque engine, DataSource dataSource, ObservationRegistry observations) {
        this.engine = engine;
        this.transactions = new JdbcTransactions(dataSource);
        this.observations = observations;
    }

    /** Uses a standalone transaction only if the caller has no active transaction. */
    public UUID submit(Submission submission) {
        return Observation.createNotStarted("durque.submit", observations)
                .observe(() -> {
                    Connection connection = transactions.current();
                    return connection == null
                            ? engine.submit(submission)
                            : engine.submit(connection, submission);
                });
    }

    private static final class JdbcTransactions extends DataSourceTransactionManager {
        @Serial private static final long serialVersionUID = 1L;

        JdbcTransactions(DataSource source) {
            super(source);
        }

        Connection current() {
            boolean active = isActualTransactionActive();
            boolean synchronizedScope = isSynchronizationActive();
            // AFTER_COMMIT events run after synchronization ends but before JDBC cleanup.
            if (active && !synchronizedScope) {
                throw new IllegalStateException("Cannot submit after transaction completion");
            }
            // Spring can also bind a connection just for cleanup. Use its JDBC enlistment test.
            if (getResource(getResourceFactory()) instanceof ConnectionHolder holder
                    && isExistingTransaction(doGetTransaction())) {
                return holder.getConnection();
            }
            if (active || (!synchronizedScope && hasBoundTransaction())) {
                throw new IllegalStateException(
                        "The active transaction does not manage Durque's DataSource");
            }
            return null;
        }

        // SYNCHRONIZATION_NEVER leaves both thread flags unset, even on another DataSource.
        private static boolean hasBoundTransaction() {
            for (Object resource : getResourceMap().values()) {
                if (resource instanceof ConnectionHolder holder
                        && holder.isSynchronizedWithTransaction()) {
                    return true;
                }
            }
            return false;
        }
    }
}
