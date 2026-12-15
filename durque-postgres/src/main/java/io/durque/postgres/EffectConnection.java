package io.durque.postgres;

import io.durque.SqlEffect;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/** Prevent accidental transaction control through the JDBC handles lent to one callback. */
final class EffectConnection {
    private final Connection connection;
    private Thread owner = Thread.currentThread();
    private SQLException violation;

    private EffectConnection(Connection target) {
        connection = view(Connection.class, target, null);
    }

    static void apply(Connection target, SqlEffect effect) throws SQLException {
        var scope = new EffectConnection(target);
        try {
            effect.apply(scope.connection);
            // A helper that swallowed a rejected rollback must not turn it into a commit.
            if (scope.violation != null) {
                throw scope.violation;
            }
        } finally {
            scope.owner = null;
        }
    }

    private static boolean controlsTransaction(String name) {
        return switch (name) {
            case "commit",
                    "rollback",
                    "setAutoCommit",
                    "setSavepoint",
                    "releaseSavepoint",
                    "setTransactionIsolation",
                    "setReadOnly",
                    "abort",
                    "close",
                    "beginRequest",
                    "endRequest",
                    "setShardingKey",
                    "setShardingKeyIfValid" ->
                    true;
            default -> false;
        };
    }
}
