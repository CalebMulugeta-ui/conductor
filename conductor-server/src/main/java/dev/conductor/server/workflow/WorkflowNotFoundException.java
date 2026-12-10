package dev.conductor.server.workflow;

public class WorkflowNotFoundException extends RuntimeException {
    public WorkflowNotFoundException(String workflowId) {
        super("No workflow with id '" + workflowId + "'");
    }
}
