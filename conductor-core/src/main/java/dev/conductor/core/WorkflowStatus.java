package dev.conductor.core;

/** Lifecycle status of a workflow execution. CANCELED will arrive with workflow cancellation (not built yet). */
public enum WorkflowStatus {
    RUNNING,
    COMPLETED,
    FAILED;

    public boolean isTerminal() {
        return this != RUNNING;
    }
}
