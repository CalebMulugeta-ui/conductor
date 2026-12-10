package dev.conductor.server.workflow;

/** {@code created} is false when the workflow already existed (idempotent start). */
public record StartResult(WorkflowExecution execution, boolean created) {
}
