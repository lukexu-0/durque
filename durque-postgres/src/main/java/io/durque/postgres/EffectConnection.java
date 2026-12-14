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
}
