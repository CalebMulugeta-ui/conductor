package dev.conductor.server;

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

    @Bean(destroyMethod = "")
    @ServiceConnection
    PostgreSQLContainer<?> postgresContainer() {
        return CONTAINER;
    }
}
