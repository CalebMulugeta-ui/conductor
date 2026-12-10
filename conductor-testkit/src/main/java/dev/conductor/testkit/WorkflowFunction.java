package dev.conductor.testkit;

/** Workflow code: deterministic orchestration. Returns the workflow result as JSON (or null). */
@FunctionalInterface
public interface WorkflowFunction {
    String run(WorkflowContext ctx, String inputJson) throws Exception;
}
