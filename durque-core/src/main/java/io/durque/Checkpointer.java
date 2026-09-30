package io.durque;

import java.sql.SQLException;

@FunctionalInterface
public interface Checkpointer {
    void save(String progress, SqlEffect effect) throws SQLException;
}
