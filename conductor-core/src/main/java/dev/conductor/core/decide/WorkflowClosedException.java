package dev.conductor.core.decide;

import dev.conductor.core.WorkflowStatus;

/** An outside request (e.g. a signal) targeted a workflow that has already closed. */
public class WorkflowClosedException extends RuntimeException {
    public WorkflowClosedException(WorkflowStatus status) {
        super("workflow is already closed (" + status + ")");
    }
}
