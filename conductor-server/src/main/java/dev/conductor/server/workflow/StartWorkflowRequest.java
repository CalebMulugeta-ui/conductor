package dev.conductor.server.workflow;

import dev.conductor.core.Payload;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

/**
 * Request to start a workflow. {@code workflowId} is optional; when given, it acts as an idempotency
 * key: starting the same id twice returns the existing execution instead of creating a second one.
 */
public record StartWorkflowRequest(
        @Size(min = 1, max = 255) String workflowId,
        @NotBlank @Size(max = 255) String workflowType,
        @NotBlank @Size(max = 255) String taskQueue,
        Payload input) {
}
