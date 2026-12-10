package dev.conductor.server.workflow;

/** The workflow id is already used by an execution of a different type or task queue. */
public class WorkflowIdConflictException extends RuntimeException {
    public WorkflowIdConflictException(String workflowId, String existingType) {
        super("Workflow id '" + workflowId + "' is already used by a workflow of type '" + existingType + "'");
    }
}
