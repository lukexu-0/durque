package io.durque.postgres;

import io.durque.DurqueException;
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

    static <T> T tx(DataSource source, Work<T> work) {
        try (var c = source.getConnection()) {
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
        } catch (SQLException e) {
            throw failure(e);
        }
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
            Object value =
                    switch (args[i]) {
                        case Enum<?> e -> e.name();
                        case Instant instant -> Timestamp.from(instant);
                        case null -> null;
                        default -> args[i];
                    };
            query.setObject(i + 1, value);
        }
    }

    static int update(Connection c, String sql, Object... args) throws SQLException {
        try (var query = c.prepareStatement(sql)) {
            bind(query, args);
            return query.executeUpdate();
        }
    }

    static <T> Optional<T> one(Connection c, String sql, Row<T> mapper, Object... args)
            throws SQLException {
        try (var query = c.prepareStatement(sql)) {
            bind(query, args);
            try (var rows = query.executeQuery()) {
                return rows.next() ? Optional.ofNullable(mapper.read(rows)) : Optional.empty();
            }
        }
    }

    static <T> List<T> list(Connection c, String sql, Row<T> mapper, Object... args)
            throws SQLException {
        try (var query = c.prepareStatement(sql)) {
            bind(query, args);
            try (var rows = query.executeQuery()) {
                var result = new ArrayList<T>();
                while (rows.next()) {
                    result.add(mapper.read(rows));
                }
                return result;
            }
        }
    }
}
