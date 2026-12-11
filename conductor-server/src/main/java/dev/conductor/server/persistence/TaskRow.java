package dev.conductor.server.persistence;

import dev.conductor.core.ActivityOptions;
import dev.conductor.core.Payload;
import java.time.Instant;
import java.util.UUID;

/**
 * One row of the tasks table. {@code options} is null for workflow tasks. {@code leasedAt} is when the
 * current lease started (null if never leased); {@code leasedAt - visibleAt} is the dispatch wait.
 */
public record TaskRow(
        long taskId,
        String workflowId,
        TaskKind kind,
        String taskQueue,
        long scheduledEventSeq,
        Long activitySeq,
        String activityType,
        Payload input,
        String status,
        int attempt,
        UUID leaseToken,
        Instant leaseExpiresAt,
        Instant attemptDeadline,
        Instant scheduleToCloseDeadline,
        ActivityOptions options,
        Payload heartbeatDetails,
        Instant visibleAt,
        Instant leasedAt) {

    public enum TaskKind { WORKFLOW, ACTIVITY }
}
