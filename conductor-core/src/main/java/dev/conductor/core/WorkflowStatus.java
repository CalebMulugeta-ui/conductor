package dev.conductor.core;

/** Lifecycle status of a workflow execution. CANCELED arrives with cancellation in M4. */
public enum WorkflowStatus {
    RUNNING,
    COMPLETED,
    FAILED;

    public boolean isTerminal() {
        return this != RUNNING;
    }
}
