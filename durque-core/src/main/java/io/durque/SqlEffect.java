package io.durque;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * A short, synchronous write in the engine's transaction. Use the supplied connection only on the
 * callback thread and only until return. Close statements and results, not the connection.
 *
 * <p>The PostgreSQL engine guards the connection and JDBC methods returning statements, result sets
 * or database metadata. Transaction control (including auto-commit and savepoints), closing or
 * aborting the connection fails the effect even if the callback catches the rejection. Unwrapping
 * these handles can only return the guarded handle itself.
 *
 * <p>This prevents accidental misuse, not hostile code. SQL is not inspected, and SQL values and
 * vendor objects are not guarded. Never issue transaction commands, change session state or retain
 * JDBC resources beyond this call.
 */
@FunctionalInterface
public interface SqlEffect {
    SqlEffect NONE = connection -> {};

    void apply(Connection connection) throws SQLException;
}
