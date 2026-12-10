package dev.conductor.server;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Real Postgres for integration tests. Import with {@code @Import(PostgresTestcontainer.class)}.
 *
 * <p>{@code @ServiceConnection} makes Spring Boot point the DataSource and Flyway at this container
 * automatically, so there are no hand-copied JDBC URLs. Spring's test-context cache reuses one context
 * (and therefore one container) across all test classes with the same configuration, so we pay the
 * container startup cost once per JVM rather than once per class.
 *
 * <p>Why not H2: the engine's correctness depends on Postgres-specific behavior (row locks,
 * FOR UPDATE SKIP LOCKED, jsonb). Testing against anything else would test the wrong database.
 */
@TestConfiguration(proxyBeanMethods = false)
public class PostgresTestcontainer {

    /** Same major version as docker-compose and production, so tests and runtime match. */
    public static final String IMAGE = "postgres:17-alpine";

    @Bean
    @ServiceConnection
    PostgreSQLContainer<?> postgresContainer() {
        return new PostgreSQLContainer<>(IMAGE);
    }
}
