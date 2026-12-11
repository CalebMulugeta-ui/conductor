package dev.conductor.server;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Real Postgres for integration tests. Import with {@code @Import(PostgresTestcontainer.class)}.
 *
 * <p>{@code @ServiceConnection} makes Spring Boot point the DataSource and Flyway at this container
 * automatically, so there are no hand-copied JDBC URLs.
 *
 * <p>The container is a JVM-wide singleton. Tests that customize beans (e.g. {@code @MockitoSpyBean})
 * get their own Spring context, and without the singleton each such context would start its own
 * container. {@code destroyMethod = ""} stops Spring from closing the shared container when one context
 * shuts down; Testcontainers' Ryuk sidecar removes it when the JVM exits. Tests isolate their data with
 * unique workflow IDs rather than truncating tables, so they can share the database safely.
 *
 * <p>Why not H2: the engine's correctness depends on Postgres-specific behavior (row locks,
 * FOR UPDATE SKIP LOCKED, jsonb). Testing against anything else would test the wrong database.
 */
@TestConfiguration(proxyBeanMethods = false)
public class PostgresTestcontainer {

    /** Same major version as docker-compose and production, so tests and runtime match. */
    public static final String IMAGE = "postgres:17-alpine";

    private static final PostgreSQLContainer<?> CONTAINER = new PostgreSQLContainer<>(IMAGE);

    /** The shared container, started, for tests that build their own application context. */
    public static PostgreSQLContainer<?> startedInstance() {
        CONTAINER.start(); // no-op if already running
        return CONTAINER;
    }

    /**
     * A JDBC URL for a separate database in the shared container, created on first use. For tests that must
     * not share rows with other Spring contexts: every cached context keeps running its background scanners
     * against its database, and a scanner in another context can act on this test's rows (it is another
     * "engine node"). Use with {@code spring.datasource.url} instead of importing this class.
     */
    public static String jdbcUrlForDatabase(String database) {
        PostgreSQLContainer<?> container = startedInstance();
        try (Connection c = DriverManager.getConnection(container.getJdbcUrl(), container.getUsername(),
                container.getPassword())) {
            boolean exists;
            try (var check = c.prepareStatement("SELECT 1 FROM pg_database WHERE datname = ?")) {
                check.setString(1, database);
                exists = check.executeQuery().next();
            }
            if (!exists) {
                try (var create = c.createStatement()) {
                    create.execute("CREATE DATABASE \"" + database + "\"");
                }
            }
        } catch (SQLException e) {
            throw new IllegalStateException("could not create test database " + database, e);
        }
        return container.getJdbcUrl().replaceFirst("/[^/?]+(\\?|$)", "/" + database + "$1");
    }

    @Bean(destroyMethod = "")
    @ServiceConnection
    PostgreSQLContainer<?> postgresContainer() {
        return CONTAINER;
    }
}
