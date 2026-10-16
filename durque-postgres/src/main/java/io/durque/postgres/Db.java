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

    static DurqueException failure(SQLException cause) {
        return new DurqueException(
                "PostgreSQL operation failed (SQLSTATE " + cause.getSQLState() + ")", cause);
    }
}
