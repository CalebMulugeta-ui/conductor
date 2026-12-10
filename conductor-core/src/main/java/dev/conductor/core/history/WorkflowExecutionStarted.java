package dev.conductor.core.history;

import static dev.conductor.core.Require.nonBlank;

import dev.conductor.core.Payload;

/** Always event 1. {@code input} may be null (workflow takes no input). */
public record WorkflowExecutionStarted(String workflowType, String taskQueue, Payload input) implements HistoryEvent {
    public WorkflowExecutionStarted {
        nonBlank(workflowType, "workflowType");
        nonBlank(taskQueue, "taskQueue");
    }
}
