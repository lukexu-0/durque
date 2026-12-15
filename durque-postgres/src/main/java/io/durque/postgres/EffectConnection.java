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

    private <T> T view(Class<T> type, Object target, Object parent) {
        InvocationHandler handler =
                (proxy, method, args) -> {
                    String name = method.getName();
                    if (method.getDeclaringClass() == Object.class) {
                        return switch (name) {
                            case "equals" -> proxy == args[0];
                            case "hashCode" -> System.identityHashCode(proxy);
                            default -> "SqlEffect " + type.getSimpleName();
                        };
                    }
                    if (owner != Thread.currentThread()) {
                        if (name.equals("isClosed")) {
                            return true;
                        }
                        throw new IllegalStateException(
                                "JDBC handle outside its SqlEffect callback");
                    }
                    if (type == Connection.class && controlsTransaction(name)) {
                        violation = new SQLException("SqlEffect cannot call Connection." + name);
                        throw violation;
                    }
                    if (name.equals("isWrapperFor")) {
                        return ((Class<?>) args[0]).isInstance(proxy);
                    }
                    if (name.equals("unwrap")) {
                        if (((Class<?>) args[0]).isInstance(proxy)) {
                            return proxy;
                        }
                        throw new SQLException("SqlEffect cannot unwrap driver handles");
                    }
                    try {
                        Object value = method.invoke(target, args);
                        return value == null
                                ? null
                                : expose(method.getReturnType(), value, proxy, parent);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                };
        return type.cast(
                Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
    }

    // Preserve JDBC back-references without handing out the pool's or driver's connection.
    private Object expose(Class<?> type, Object value, Object source, Object parent) {
        if (type == Connection.class) {
            return connection;
        }
        if (type == Statement.class && parent instanceof Statement) {
            return parent;
        }
        if (type == Statement.class
                || type == PreparedStatement.class
                || type == CallableStatement.class
                || type == ResultSet.class
                || type == DatabaseMetaData.class) {
            return view(type, value, source);
        }
        return value;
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
