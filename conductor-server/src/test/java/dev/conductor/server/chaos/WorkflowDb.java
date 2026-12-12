package dev.conductor.server.chaos;

import dev.conductor.core.history.RecordedEvent;
import dev.conductor.server.persistence.EventCodec;
import java.time.OffsetDateTime;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Reads engine state straight from Postgres. The engine runs in another JVM, so there are no beans to
 * ask; the database is the source of truth anyway.
 */
final class WorkflowDb {

    private final JdbcClient jdbc;
    private final EventCodec codec = new EventCodec();

    WorkflowDb(PostgreSQLContainer<?> db) {
        this(db, db.getJdbcUrl());
    }

    /** @param jdbcUrl a database in {@code db}'s server */
    WorkflowDb(PostgreSQLContainer<?> db, String jdbcUrl) {
        this.jdbc = JdbcClient.create(new DriverManagerDataSource(jdbcUrl, db.getUsername(), db.getPassword()));
    }

    /** For queries the helpers above don't cover (benchmarks). */
    JdbcClient jdbc() {
        return jdbc;
    }

    Map<String, String> statuses(Collection<String> workflowIds) {
        return jdbc.sql("SELECT workflow_id, status FROM workflow_executions WHERE workflow_id = ANY(?)")
                .param(workflowIds.toArray(String[]::new))
                .query((rs, n) -> Map.entry(rs.getString(1), rs.getString(2)))
                .list().stream().collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    long countWithStatus(Collection<String> workflowIds, String status) {
        return statuses(workflowIds).values().stream().filter(status::equals).count();
    }

    String result(String workflowId) {
        return jdbc.sql("SELECT result::text FROM workflow_executions WHERE workflow_id = ?")
                .param(workflowId).query(String.class).single();
    }

    long eventCount(Collection<String> workflowIds) {
        return jdbc.sql("SELECT count(*) FROM workflow_events WHERE workflow_id = ANY(?)")
                .param(workflowIds.toArray(String[]::new)).query(Long.class).single();
    }

    /** Tasks that never finished. A completed workflow must leave none behind. */
    long unfinishedTasks(Collection<String> workflowIds) {
        return jdbc.sql("SELECT count(*) FROM tasks WHERE workflow_id = ANY(?) AND status <> 'COMPLETED'")
                .param(workflowIds.toArray(String[]::new)).query(Long.class).single();
    }

    /** Outbox rows not yet published (all workflows). */
    long outboxBacklog() {
        return jdbc.sql("SELECT count(*) FROM event_outbox").query(Long.class).single();
    }

    List<RecordedEvent> history(String workflowId) {
        return jdbc.sql("""
                        SELECT seq, event_type, attributes::text AS attributes, created_at
                        FROM workflow_events WHERE workflow_id = ? ORDER BY seq
                        """)
                .param(workflowId)
                .query((rs, n) -> new RecordedEvent(
                        rs.getLong("seq"),
                        rs.getObject("created_at", OffsetDateTime.class).toInstant(),
                        codec.fromJson(rs.getString("event_type"), rs.getString("attributes"))))
                .list();
    }
}
