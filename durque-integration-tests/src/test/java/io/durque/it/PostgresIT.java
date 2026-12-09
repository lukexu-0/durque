package io.durque.it;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Each class owns one disposable database, even when sharing an external PostgreSQL server. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
abstract class PostgresIT {
    protected static final String ADMIN_URL;
    private static final String ADMIN_USER;
    private static final String ADMIN_PASSWORD;

    static {
        String url = System.getenv("DURQUE_TEST_URL");
        if (url != null) {
            ADMIN_URL = url;
            ADMIN_USER = System.getenv().getOrDefault("DURQUE_TEST_USER", "postgres");
            ADMIN_PASSWORD = System.getenv().getOrDefault("DURQUE_TEST_PASSWORD", "");
        } else {
            var postgres = new PostgreSQLContainer("postgres:18.7-alpine3.25");
            postgres.start();
            Runtime.getRuntime().addShutdownHook(new Thread(postgres::stop));
            ADMIN_URL = postgres.getJdbcUrl();
            ADMIN_USER = postgres.getUsername();
            ADMIN_PASSWORD = postgres.getPassword();
        }
    }

    private final String database = "durque_test_" + UUID.randomUUID().toString().replace("-", "");
    protected final String jdbcUrl =
            ADMIN_URL.substring(0, ADMIN_URL.lastIndexOf('/') + 1) + database;
    protected final String username = ADMIN_USER;
    protected final String password = ADMIN_PASSWORD;
    protected DataSource dataSource;
    protected JdbcTemplate jdbc;
    private HikariDataSource pool;

    @BeforeAll
    final void createTestDatabase() throws SQLException {
        admin("CREATE DATABASE " + database);
        var config = new HikariConfig();
        config.setJdbcUrl(jdbcUrl);
        config.setUsername(username);
        config.setPassword(password);
        config.setMaximumPoolSize(16);
        config.setMinimumIdle(1);
        config.setConnectionTimeout(5000);
        pool = new HikariDataSource(config);
        dataSource = pool;
        jdbc = new JdbcTemplate(dataSource);
    }

    @AfterAll
    final void dropTestDatabase() throws SQLException {
        if (pool != null) {
            pool.close();
        }
        admin("DROP DATABASE IF EXISTS " + database + " WITH (FORCE)");
    }

    private static void admin(String sql) throws SQLException {
        try (var connection = DriverManager.getConnection(ADMIN_URL, ADMIN_USER, ADMIN_PASSWORD);
                var statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }
}
