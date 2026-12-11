package dev.conductor.server.persistence;

import dev.conductor.core.ActivityOptions;
import dev.conductor.core.Failure;
import dev.conductor.core.Payload;
import dev.conductor.core.history.ActivityTaskScheduled;
import dev.conductor.server.persistence.TaskRow.TaskKind;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * The work queue. All lease arithmetic uses the database clock ({@code now()}), so engine nodes with
 * skewed clocks still agree on when a lease expires.
 */
@Repository
public class TaskRepository {

    private static final String COLUMNS = """
            task_id, workflow_id, kind, task_queue, scheduled_event_seq, activity_seq, activity_type,
            input::text AS input, status, attempt, lease_token, lease_expires_at, attempt_deadline,
            schedule_to_close_deadline, options::text AS options, heartbeat_details::text AS heartbeat_details,
            visible_at, leased_at, trace_context::text AS trace_context
            """;

    private final JdbcClient jdbc;
    private final EventCodec codec;

    public TaskRepository(JdbcClient jdbc, EventCodec codec) {
        this.jdbc = jdbc;
        this.codec = codec;
    }

    // ---------- creation (called by EventStore inside a transition) ----------

    public void insertWorkflowTask(String workflowId, String taskQueue, long scheduledEventSeq, Instant visibleAt,
                                   Map<String, String> traceContext) {
        jdbc.sql("""
                        INSERT INTO tasks (workflow_id, kind, task_queue, scheduled_event_seq, status, visible_at,
                                           trace_context)
                        VALUES (:workflowId, 'WORKFLOW', :taskQueue, :seq, 'PENDING', :visibleAt,
                                CAST(:traceContext AS jsonb))
                        """)
                .param("workflowId", workflowId)
                .param("taskQueue", taskQueue)
                .param("seq", scheduledEventSeq)
                .param("visibleAt", utc(visibleAt))
                .param("traceContext", traceContextJson(traceContext))
                .update();
    }

    public void insertActivityTask(String workflowId, long scheduledEventSeq, ActivityTaskScheduled activity,
                                   Instant now, Map<String, String> traceContext) {
        Duration scheduleToClose = activity.options().scheduleToCloseTimeout();
        jdbc.sql("""
                        INSERT INTO tasks (workflow_id, kind, task_queue, scheduled_event_seq, activity_seq,
                                           activity_type, input, status, visible_at, options,
                                           schedule_to_close_deadline, trace_context)
                        VALUES (:workflowId, 'ACTIVITY', :taskQueue, :seq, :activitySeq,
                                :activityType, CAST(:input AS jsonb), 'PENDING', :now, CAST(:options AS jsonb),
                                :deadline, CAST(:traceContext AS jsonb))
                        """)
                .param("workflowId", workflowId)
                .param("taskQueue", activity.taskQueue())
                .param("seq", scheduledEventSeq)
                .param("activitySeq", activity.activitySeq())
                .param("activityType", activity.activityType())
                .param("input", activity.input() == null ? null : activity.input().json())
                .param("now", utc(now))
                .param("options", codec.write(activity.options()))
                .param("deadline", scheduleToClose == null ? null : utc(now.plus(scheduleToClose)))
                .param("traceContext", traceContextJson(traceContext))
                .update();
    }

    /** Postgres channel on which engine nodes announce new tasks to each other ({@code TaskWakeupListener}). */
    public static final String WAKEUP_CHANNEL = "conductor_tasks";

    /**
     * Tells every engine node's listener that this transaction created work on a queue. NOTIFY is
     * transactional: Postgres delivers it only if and when the transaction commits, so no node is woken to
     * look for a row it can't see yet (the same guarantee as TaskNotifier's after-commit hook). Identical
     * notifications within one transaction are delivered once.
     */
    public void notifyOtherNodes(TaskKind kind, String taskQueue) {
        jdbc.sql("SELECT pg_notify(?, ?)")
                .param(WAKEUP_CHANNEL)
                .param(kind.name() + "/" + taskQueue)
                .query((rs, n) -> n) // pg_notify returns void; read and discard the one row
                .list();
    }

    // ---------- polling ----------

    /**
     * Locks the oldest visible pending task on a queue, skipping rows other pollers have locked.
     *
     * <p>{@code FOR UPDATE SKIP LOCKED} is what makes a SQL table work as a concurrent queue: N pollers
     * each get a different row instead of all blocking on the first one (plain FOR UPDATE) or all reading
     * the same one (no lock). The lock lasts until the caller's transaction commits the lease.
     */
    public Optional<TaskRow> lockNextPending(TaskKind kind, String taskQueue) {
        return jdbc.sql("SELECT " + COLUMNS + """
                        FROM tasks
                        WHERE status = 'PENDING' AND kind = :kind AND task_queue = :queue AND visible_at <= now()
                        ORDER BY visible_at, task_id
                        LIMIT 1
                        FOR UPDATE SKIP LOCKED
                        """)
                .param("kind", kind.name())
                .param("queue", taskQueue)
                .query(this::map)
                .optional();
    }

    /**
     * Leases a locked pending task: new fencing token, lease expiry, attempt deadline. The lease never
     * outlives the schedule-to-close deadline ({@code LEAST} ignores NULLs in Postgres).
     */
    public TaskRow lease(long taskId, String owner, Duration lease, Duration attemptTimeout) {
        return jdbc.sql("""
                        UPDATE tasks
                        SET status = 'LEASED',
                            lease_token = gen_random_uuid(),
                            lease_owner = :owner,
                            leased_at = now(),
                            lease_expires_at = LEAST(now() + CAST(:leaseMs AS bigint) * interval '1 millisecond',
                                                     schedule_to_close_deadline),
                            attempt_deadline = now() + CAST(:attemptMs AS bigint) * interval '1 millisecond',
                            last_heartbeat_at = NULL
                        WHERE task_id = :id
                        RETURNING""" + " " + COLUMNS)
                .param("owner", owner)
                .param("leaseMs", lease.toMillis())
                .param("attemptMs", attemptTimeout.toMillis())
                .param("id", taskId)
                .query(this::map)
                .single();
    }

    // ---------- fenced operations ----------

    public Optional<TaskRow> find(long taskId) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM tasks WHERE task_id = ?")
                .param(taskId)
                .query(this::map)
                .optional();
    }

    /**
     * Locks the task only if the caller still holds its lease. An empty result means the lease was lost:
     * it expired and the task was re-leased (new token) or already finished. This check is the fence that
     * stops a slow "zombie" worker from completing a task someone else now owns.
     */
    public Optional<TaskRow> lockLeased(long taskId, UUID leaseToken) {
        return jdbc.sql("SELECT " + COLUMNS + """
                        FROM tasks WHERE task_id = :id AND lease_token = :token AND status = 'LEASED'
                        FOR UPDATE
                        """)
                .param("id", taskId)
                .param("token", leaseToken)
                .query(this::map)
                .optional();
    }

    public Optional<TaskRow> lockPending(long taskId) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM tasks WHERE task_id = ? AND status = 'PENDING' FOR UPDATE")
                .param(taskId)
                .query(this::map)
                .optional();
    }

    public void markCompleted(long taskId) {
        jdbc.sql("""
                        UPDATE tasks SET status = 'COMPLETED', lease_token = NULL, lease_expires_at = NULL
                        WHERE task_id = ?
                        """)
                .param(taskId)
                .update();
    }

    /** Puts a failed attempt back in the queue: same row, next attempt, invisible until the backoff passes. */
    public void scheduleRetry(long taskId, Duration delay, Failure lastFailure) {
        jdbc.sql("""
                        UPDATE tasks
                        SET status = 'PENDING',
                            attempt = attempt + 1,
                            visible_at = now() + CAST(:delayMs AS bigint) * interval '1 millisecond',
                            lease_token = NULL, lease_owner = NULL, lease_expires_at = NULL,
                            attempt_deadline = NULL, last_failure = CAST(:failure AS jsonb)
                        WHERE task_id = :id
                        """)
                .param("delayMs", delay.toMillis())
                .param("failure", codec.write(lastFailure))
                .param("id", taskId)
                .update();
    }

    /**
     * Records a heartbeat: optional progress details, and (with a heartbeat timeout) a lease extension that
     * never passes the attempt or schedule-to-close deadline. Fenced by token, and refused once the lease
     * has already expired, even if the reaper hasn't processed it yet. Returns false if refused.
     */
    public boolean heartbeat(long taskId, UUID leaseToken, Payload details, Duration heartbeatTimeout) {
        int rows = jdbc.sql("""
                        UPDATE tasks
                        SET last_heartbeat_at = now(),
                            heartbeat_details = COALESCE(CAST(:details AS jsonb), heartbeat_details),
                            lease_expires_at = LEAST(
                                COALESCE(now() + CAST(:hbMs AS bigint) * interval '1 millisecond', lease_expires_at),
                                attempt_deadline,
                                schedule_to_close_deadline)
                        WHERE task_id = :id AND lease_token = :token AND status = 'LEASED'
                          AND lease_expires_at > now()
                        """)
                .param("details", details == null ? null : details.json())
                .param("hbMs", heartbeatTimeout == null ? null : heartbeatTimeout.toMillis())
                .param("id", taskId)
                .param("token", leaseToken)
                .update();
        return rows == 1;
    }

    // ---------- reaper scans (no locks: the reaper re-checks each row under the workflow lock) ----------

    public record ExpiredLease(long taskId, String workflowId, UUID leaseToken) {
    }

    public List<ExpiredLease> findExpiredLeases(int limit) {
        return jdbc.sql("""
                        SELECT task_id, workflow_id, lease_token FROM tasks
                        WHERE status = 'LEASED' AND lease_expires_at <= now()
                        ORDER BY lease_expires_at
                        LIMIT ?
                        """)
                .param(limit)
                .query((rs, n) -> new ExpiredLease(rs.getLong(1), rs.getString(2), rs.getObject(3, UUID.class)))
                .list();
    }

    public record OverdueTask(long taskId, String workflowId) {
    }

    public List<OverdueTask> findPendingPastScheduleToClose(int limit) {
        return jdbc.sql("""
                        SELECT task_id, workflow_id FROM tasks
                        WHERE status = 'PENDING' AND schedule_to_close_deadline IS NOT NULL
                          AND schedule_to_close_deadline <= now()
                        ORDER BY schedule_to_close_deadline
                        LIMIT ?
                        """)
                .param(limit)
                .query((rs, n) -> new OverdueTask(rs.getLong(1), rs.getString(2)))
                .list();
    }

    public Instant dbNow() {
        return jdbc.sql("SELECT now()").query(OffsetDateTime.class).single().toInstant();
    }

    // ---------- mapping ----------

    private TaskRow map(ResultSet rs, int rowNum) throws SQLException {
        String input = rs.getString("input");
        String options = rs.getString("options");
        String details = rs.getString("heartbeat_details");
        TaskKind kind = TaskKind.valueOf(rs.getString("kind"));
        // wasNull() refers to the most recently read column, so read activity_seq on its own line.
        long rawActivitySeq = rs.getLong("activity_seq");
        Long activitySeq = rs.wasNull() ? null : rawActivitySeq;
        return new TaskRow(
                rs.getLong("task_id"),
                rs.getString("workflow_id"),
                kind,
                rs.getString("task_queue"),
                rs.getLong("scheduled_event_seq"),
                activitySeq,
                rs.getString("activity_type"),
                input == null ? null : new Payload(input),
                rs.getString("status"),
                rs.getInt("attempt"),
                rs.getObject("lease_token", UUID.class),
                SqlTime.instant(rs, "lease_expires_at"),
                SqlTime.instant(rs, "attempt_deadline"),
                SqlTime.instant(rs, "schedule_to_close_deadline"),
                kind == TaskKind.ACTIVITY && options != null ? codec.read(options, ActivityOptions.class) : null,
                details == null ? null : new Payload(details),
                SqlTime.instant(rs, "visible_at"),
                SqlTime.instant(rs, "leased_at"),
                traceContext(rs.getString("trace_context")));
    }

    private String traceContextJson(Map<String, String> traceContext) {
        return traceContext == null || traceContext.isEmpty() ? null : codec.write(traceContext);
    }

    @SuppressWarnings("unchecked")
    private Map<String, String> traceContext(String json) {
        return json == null ? Map.of() : Map.copyOf(codec.read(json, Map.class));
    }

    private static OffsetDateTime utc(Instant instant) {
        return instant.atOffset(ZoneOffset.UTC);
    }
}
