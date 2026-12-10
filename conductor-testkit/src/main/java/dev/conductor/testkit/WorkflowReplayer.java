package dev.conductor.testkit;

import dev.conductor.proto.v1.Command;
import dev.conductor.proto.v1.CompleteWorkflowCommand;
import dev.conductor.proto.v1.FailWorkflowCommand;
import dev.conductor.proto.v1.HistoryEvent;
import java.util.ArrayList;
import java.util.List;

/**
 * Runs workflow code from the top against the full history (SPEC §3.1) and turns the outcome into
 * either commands or a workflow-task failure. Pure: no I/O, so it is unit-tested without a server.
 */
final class WorkflowReplayer {

    private WorkflowReplayer() {
    }

    static WorkflowTaskResult replay(WorkflowFunction function, String workflowId, List<HistoryEvent> history) {
        WorkflowContext ctx = new WorkflowContext(workflowId, history);
        try {
            Command terminal;
            try {
                String result = function.run(ctx, ctx.inputJson());
                CompleteWorkflowCommand.Builder complete = CompleteWorkflowCommand.newBuilder();
                if (result != null) {
                    complete.setResult(WorkflowContext.payload(result));
                }
                terminal = Command.newBuilder().setCompleteWorkflow(complete).build();
            } catch (WorkflowBlocked blocked) {
                terminal = null; // waiting on an activity: send only the new commands (maybe none)
            } catch (Exception e) {
                terminal = Command.newBuilder().setFailWorkflow(FailWorkflowCommand.newBuilder()
                        .setFailure(TestWorker.failure(
                                e instanceof NonRetryableException n ? n.failureType() : e.getClass().getSimpleName(),
                                String.valueOf(e.getMessage()), false))).build();
            }
            // However the run ended, it must have reached every step history already recorded.
            ctx.requireAllRecordedStepsReached();
            List<Command> commands = new ArrayList<>(ctx.commands());
            if (terminal != null) {
                commands.add(terminal);
            }
            return WorkflowTaskResult.completed(commands);
        } catch (NonDeterminismError e) {
            return WorkflowTaskResult.failed(TestWorker.failure("NonDeterminismError", e.getMessage(), true));
        }
    }
}
