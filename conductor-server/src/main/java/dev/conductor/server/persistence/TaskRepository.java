package dev.conductor.server.persistence;

import dev.conductor.core.history.ActivityTaskScheduled;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/** Inserts tasks into the work queue. Leasing, completion and retries arrive in M2. */
@Repository
public class TaskRepository {

    private final JdbcClient jdbc;

    public TaskRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void insertWorkflowTask(String workflowId, String taskQueue, long scheduledEventSeq, Instant visibleAt) {
        jdbc.sql("""
                        INSERT INTO tasks (workflow_id, kind, task_queue, scheduled_event_seq, status, visible_at)
                        VALUES (:workflowId, 'WORKFLOW', :taskQueue, :seq, 'PENDING', :visibleAt)
                        """)
                .param("workflowId", workflowId)
                .param("taskQueue", taskQueue)
                .param("seq", scheduledEventSeq)
                .param("visibleAt", utc(visibleAt))
                .update();
    }

    public void insertActivityTask(String workflowId, long scheduledEventSeq, ActivityTaskScheduled activity,
                                   Instant visibleAt) {
        jdbc.sql("""
                        INSERT INTO tasks (workflow_id, kind, task_queue, scheduled_event_seq, activity_seq,
                                           activity_type, input, status, visible_at)
                        VALUES (:workflowId, 'ACTIVITY', :taskQueue, :seq, :activitySeq,
                                :activityType, CAST(:input AS jsonb), 'PENDING', :visibleAt)
                        """)
                .param("workflowId", workflowId)
                .param("taskQueue", activity.taskQueue())
                .param("seq", scheduledEventSeq)
                .param("activitySeq", activity.activitySeq())
                .param("activityType", activity.activityType())
                .param("input", activity.input() == null ? null : activity.input().json())
                .param("visibleAt", utc(visibleAt))
                .update();
    }

    private static OffsetDateTime utc(Instant instant) {
        return instant.atOffset(ZoneOffset.UTC);
    }
}
