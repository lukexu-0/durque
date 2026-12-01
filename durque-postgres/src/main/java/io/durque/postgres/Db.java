package io.durque.postgres;

import io.durque.DurqueException;
import io.durque.SqlEffect;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import javax.sql.DataSource;

/** The JDBC boundary. A transaction is never transparently retried, especially after commit. */
final class Db {
    private Db() {}

    @FunctionalInterface
    interface Work<T> {
        T apply(Connection connection) throws SQLException;
    }

    @FunctionalInterface
    interface Row<T> {
        T read(ResultSet row) throws SQLException;
    }

    /** Independent probes do not need explicit BEGIN/COMMIT round trips. */
    static <T> T read(DataSource source, Work<T> work) {
        try (var c = source.getConnection()) {
            return work.apply(c);
        } catch (SQLException e) {
            throw failure(e);
        }
    }

    static void write(DataSource source, SqlEffect operation) {
        tx(
                source,
                c -> {
                    operation.apply(c);
                    return null;
                });
    }

    static <T> T tx(DataSource source, Work<T> work) {
        return read(
                source,
                c -> {
                    // Admission needs a new snapshot after acquiring the tenant lock. A host pool
                    // may default to REPEATABLE READ. Never change a caller-owned transaction.
                    if (c.getTransactionIsolation() != Connection.TRANSACTION_READ_COMMITTED) {
                        c.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
                    }
                    c.setAutoCommit(false);
                    try {
                        T result = work.apply(c);
                        c.commit();
                        return result;
                    } catch (Throwable failure) {
                        try {
                            c.rollback();
                        } catch (SQLException rollback) {
                            failure.addSuppressed(rollback);
                        }
                        throw failure;
                    }
                });
    }

    static DurqueException failure(SQLException cause) {
        return new DurqueException(
                "PostgreSQL operation failed (SQLSTATE " + cause.getSQLState() + ")", cause);
    }

    static Instant instant(ResultSet row, String column) throws SQLException {
        Timestamp ts = row.getTimestamp(column);
        return ts == null ? null : ts.toInstant();
    }

    static void bind(PreparedStatement query, Object... args) throws SQLException {
        for (int i = 0; i < args.length; i++) {
            // Keep null and non-null text parameters the same JDBC type. Alternating varchar
            // and unspecified parameters otherwise invalidates server-side prepared plans.
            switch (args[i]) {
                case null -> query.setString(i + 1, null);
                case Enum<?> e -> query.setString(i + 1, e.name());
                case Instant instant -> query.setTimestamp(i + 1, Timestamp.from(instant));
                default -> query.setObject(i + 1, args[i]);
            }
        }
    }

    static int update(Connection c, String sql, Object... args) throws SQLException {
        try (var query = c.prepareStatement(sql)) {
            bind(query, args);
            return query.executeUpdate();
        }
    }

    static <T> T query(Connection c, String sql, Row<T> reader, Object... args)
            throws SQLException {
        try (var query = c.prepareStatement(sql)) {
            bind(query, args);
            try (var rows = query.executeQuery()) {
                return reader.read(rows);
            }
        }
    }

    static <T> Optional<T> one(Connection c, String sql, Row<T> mapper, Object... args)
            throws SQLException {
        return query(
                c,
                sql,
                rs -> rs.next() ? Optional.ofNullable(mapper.read(rs)) : Optional.empty(),
                args);
    }

    static <T> List<T> list(Connection c, String sql, Row<T> mapper, Object... args)
            throws SQLException {
        return query(
                c,
                sql,
                rows -> {
                    var result = new ArrayList<T>();
                    while (rows.next()) {
                        result.add(mapper.read(rows));
                    }
                    return result;
                },
                args);
    }
}
