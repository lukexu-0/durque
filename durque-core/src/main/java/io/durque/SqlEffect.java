package io.durque;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * A short, transactional write using the engine's connection. Do not commit, roll back, or close
 * it.
 */
@FunctionalInterface
public interface SqlEffect {
    SqlEffect NONE = connection -> {};

    void apply(Connection connection) throws SQLException;
}
