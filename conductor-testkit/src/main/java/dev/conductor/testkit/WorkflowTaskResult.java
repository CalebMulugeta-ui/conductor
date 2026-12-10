package dev.conductor.testkit;

import dev.conductor.proto.v1.Command;
import dev.conductor.proto.v1.Failure;
import java.util.List;

/**
 * What one workflow task produced: commands to send with CompleteWorkflowTask, or (if {@code failure}
 * is set) an error to report with FailWorkflowTask.
 */
record WorkflowTaskResult(List<Command> commands, Failure failure) {

    static WorkflowTaskResult completed(List<Command> commands) {
        return new WorkflowTaskResult(List.copyOf(commands), null);
    }

    static WorkflowTaskResult failed(Failure failure) {
        return new WorkflowTaskResult(List.of(), failure);
    }
}
