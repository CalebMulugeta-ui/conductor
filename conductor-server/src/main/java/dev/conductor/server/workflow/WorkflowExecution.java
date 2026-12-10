package dev.conductor.server.workflow;

import dev.conductor.core.Failure;
import dev.conductor.core.Payload;
import dev.conductor.core.WorkflowStatus;
import java.time.Instant;

/** Read model of one execution (a row of the workflow_executions projection). */
public record WorkflowExecution(
        String workflowId,
        String workflowType,
        String taskQueue,
        WorkflowStatus status,
        Payload input,
        Payload result,
        Failure failure,
        Instant createdAt,
        Instant updatedAt,
        Instant closedAt) {
}
