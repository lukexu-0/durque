package io.durque.spring;

import static org.springframework.transaction.support.TransactionSynchronizationManager.getResource;
import static org.springframework.transaction.support.TransactionSynchronizationManager.getResourceMap;
import static org.springframework.transaction.support.TransactionSynchronizationManager.getSynchronizations;
import static org.springframework.transaction.support.TransactionSynchronizationManager.isActualTransactionActive;
import static org.springframework.transaction.support.TransactionSynchronizationManager.isSynchronizationActive;
import static org.springframework.transaction.support.TransactionSynchronizationManager.registerSynchronization;

import io.durque.Submission;
import io.durque.postgres.Durque;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import java.io.Serial;
import java.sql.Connection;
import java.util.UUID;
import java.util.WeakHashMap;
import javax.sql.DataSource;
import org.springframework.jdbc.datasource.ConnectionHolder;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionSynchronization;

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
                    if (connection == null) {
                        return engine.submit(submission);
                    }
                    UUID id = engine.submit(connection, submission);
                    if (isActualTransactionActive() && isSynchronizationActive()) {
                        signalOnCommit();
                    }
                    return id;
                });
    }

    private void signalOnCommit() {
        // Spring suspends and restores this list with the transaction, including REQUIRES_NEW.
        for (var sync : getSynchronizations()) {
            if (sync instanceof Wakeup wakeup && wakeup.engine == engine) {
                wakeup.pending = true;
                return;
            }
        }
        registerSynchronization(new Wakeup(engine));
    }

    private static final class Wakeup implements TransactionSynchronization {
        private final Durque engine;
        private boolean pending = true;
        private WeakHashMap<Object, Boolean> savepoints;

        Wakeup(Durque engine) {
            this.engine = engine;
        }

        @Override
        public void savepoint(Object savepoint) {
            // Spring has no release callback. Do not retain savepoints after their scopes end.
            if (savepoints == null) {
                savepoints = new WeakHashMap<>();
            }
            savepoints.put(savepoint, pending);
        }

        @Override
        public void savepointRollback(Object savepoint) {
            // An unseen savepoint predates the first submission in this transaction.
            pending = savepoints != null && savepoints.getOrDefault(savepoint, false);
        }

        @Override
        public void afterCompletion(int status) {
            // Unlike afterCommit, a failed hint here cannot fail an already committed call.
            if (status == STATUS_COMMITTED && pending) {
                engine.signal();
            }
        }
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
                    && enlisted()) {
                if (hasOtherTransaction(holder)) {
                    throw new IllegalStateException(
                            "Ambiguous active JDBC transactions on multiple DataSources");
                }
                return holder.getConnection();
            }
            if (active || (!synchronizedScope && hasOtherTransaction(null))) {
                throw new IllegalStateException(
                        "The active transaction does not manage Durque's DataSource");
            }
            return null;
        }

        private boolean enlisted() {
            return isExistingTransaction(doGetTransaction());
        }

        // A different transaction manager's REQUIRES_NEW suspends Spring synchronization
        // without necessarily unbinding our JDBC holder. A cleanup-only holder doesn't count.
        private static boolean hasOtherTransaction(ConnectionHolder ours) {
            for (var entry : getResourceMap().entrySet()) {
                if (entry.getValue() instanceof ConnectionHolder holder
                        && holder != ours
                        && entry.getKey() instanceof DataSource other
                        && new JdbcTransactions(other).enlisted()) {
                    return true;
                }
            }
            return false;
        }
    }
}
