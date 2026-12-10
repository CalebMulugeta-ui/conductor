package dev.conductor.server.persistence;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.conductor.core.Failure;
import dev.conductor.core.Payload;
import dev.conductor.core.WorkflowStatus;
import dev.conductor.core.history.WorkflowExecutionStarted;
import dev.conductor.core.state.WorkflowState;
import dev.conductor.server.workflow.WorkflowExecution;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** The {@code workflow_executions} projection: current state per workflow, and the per-workflow lock. */
@Repository
public class WorkflowExecutionRepository {

    private final JdbcClient jdbc;
    private final ObjectMapper mapper;

    public WorkflowExecutionRepository(JdbcClient jdbc, ObjectMapper mapper) {
        this.jdbc = jdbc;
        this.mapper = mapper;
    }

    /**
     * Inserts the execution row unless one with this id exists. Returns true if this call created it.
     *
     * <p>{@code ON CONFLICT DO NOTHING} makes concurrent starts with the same id safe without a
     * check-then-insert race: a second inserter blocks on the first's uncommitted row, then (if the first
     * commits) inserts nothing and gets 0 rows back.
     */
    public boolean insertIfAbsent(String workflowId, WorkflowExecutionStarted started) {
        int rows = jdbc.sql("""
                        INSERT INTO workflow_executions (workflow_id, workflow_type, task_queue, status, input)
                        VALUES (:id, :type, :queue, 'RUNNING', CAST(:input AS jsonb))
                        ON CONFLICT (workflow_id) DO NOTHING
                        """)
                .param("id", workflowId)
                .param("type", started.workflowType())
                .param("queue", started.taskQueue())
                .param("input", started.input() == null ? null : started.input().json())
                .update();
        return rows == 1;
    }

    /**
     * Takes the per-workflow row lock for the rest of the transaction. Returns false if no such workflow.
     * Every transition calls this first, so transitions on one workflow run one at a time while
     * different workflows proceed in parallel.
     */
    public boolean lockForUpdate(String workflowId) {
        return jdbc.sql("SELECT 1 FROM workflow_executions WHERE workflow_id = ? FOR UPDATE")
                .param(workflowId)
                .query(Integer.class)
                .optional()
                .isPresent();
    }

    /**
     * Like {@link #lockForUpdate}, but gives up instead of waiting if another transaction holds the row.
     * False means "locked elsewhere" (or no such workflow). Background scanners use this so N engine nodes
     * divide the due work between them instead of queueing on the same rows.
     */
    public boolean tryLockForUpdate(String workflowId) {
        return jdbc.sql("SELECT 1 FROM workflow_executions WHERE workflow_id = ? FOR UPDATE SKIP LOCKED")
                .param(workflowId)
                .query(Integer.class)
                .optional()
                .isPresent();
    }

    public boolean exists(String workflowId) {
        return jdbc.sql("SELECT 1 FROM workflow_executions WHERE workflow_id = ?")
                .param(workflowId)
                .query(Integer.class)
                .optional()
                .isPresent();
    }

    public Optional<WorkflowExecution> find(String workflowId) {
        return jdbc.sql("""
                        SELECT workflow_id, workflow_type, task_queue, status, input::text AS input,
                               result::text AS result, failure::text AS failure,
                               created_at, updated_at, closed_at
                        FROM workflow_executions WHERE workflow_id = ?
                        """)
                .param(workflowId)
                .query(this::mapExecution)
                .optional();
    }

    /** Rewrites the projection from freshly evolved state. Called by EventStore in the same transaction. */
    void updateProjection(String workflowId, WorkflowState state, Instant now) {
        jdbc.sql("""
                        UPDATE workflow_executions
                        SET status = :status,
                            result = CAST(:result AS jsonb),
                            failure = CAST(:failure AS jsonb),
                            next_event_seq = :nextSeq,
                            workflow_task_open = :taskOpen,
                            updated_at = :now,
                            closed_at = :closedAt
                        WHERE workflow_id = :id
                        """)
                .param("status", state.status().name())
                .param("result", state.result() == null ? null : state.result().json())
                .param("failure", state.failure() == null ? null : writeJson(state.failure()))
                .param("nextSeq", state.lastSeq() + 1)
                .param("taskOpen", state.workflowTask().isPresent())
                .param("now", now.atOffset(ZoneOffset.UTC))
                .param("closedAt", state.isClosed() ? now.atOffset(ZoneOffset.UTC) : null)
                .param("id", workflowId)
                .update();
    }

    private WorkflowExecution mapExecution(ResultSet rs, int rowNum) throws SQLException {
        String input = rs.getString("input");
        String result = rs.getString("result");
        String failure = rs.getString("failure");
        return new WorkflowExecution(
                rs.getString("workflow_id"),
                rs.getString("workflow_type"),
                rs.getString("task_queue"),
                WorkflowStatus.valueOf(rs.getString("status")),
                input == null ? null : new Payload(input),
                result == null ? null : new Payload(result),
                failure == null ? null : readFailure(failure),
                SqlTime.instant(rs, "created_at"),
                SqlTime.instant(rs, "updated_at"),
                SqlTime.instant(rs, "closed_at"));
    }

    private String writeJson(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private Failure readFailure(String json) {
        try {
            return mapper.readValue(json, Failure.class);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}
