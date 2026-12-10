package dev.conductor.core.decide;

import dev.conductor.core.Failure;
import dev.conductor.core.command.Command;
import dev.conductor.core.command.CompleteWorkflow;
import dev.conductor.core.command.FailWorkflow;
import dev.conductor.core.command.ScheduleActivity;
import dev.conductor.core.history.ActivityTaskScheduled;
import dev.conductor.core.history.HistoryEvent;
import dev.conductor.core.history.WorkflowExecutionCompleted;
import dev.conductor.core.history.WorkflowExecutionFailed;
import dev.conductor.core.history.WorkflowTaskCompleted;
import dev.conductor.core.history.WorkflowTaskFailed;
import dev.conductor.core.history.WorkflowTaskScheduled;
import dev.conductor.core.history.WorkflowTaskTimedOut;
import dev.conductor.core.state.WorkflowState;
import dev.conductor.core.state.WorkflowTaskState;
import java.util.ArrayList;
import java.util.List;

/**
 * The "decide" half of event sourcing: pure functions from current state (plus an input) to the events
 * that should be appended. The engine runs them inside EventStore.transition, which then validates the
 * events by applying them to state. Keeping them here means the scheduling rules, especially "at most one
 * workflow task at a time" (SPEC §6.2), are unit-tested without a database.
 */
public final class WorkflowDecisions {

    private WorkflowDecisions() {
    }

    /** A worker returned commands for the in-flight workflow task. */
    public static List<HistoryEvent> completeWorkflowTask(WorkflowState state, List<Command> commands) {
        WorkflowTaskState task = requireStartedTask(state);
        List<HistoryEvent> events = new ArrayList<>();
        events.add(new WorkflowTaskCompleted(task.scheduledSeq(), task.startedSeq()));

        boolean closed = false;
        for (Command command : commands) {
            if (closed) {
                throw new IllegalArgumentException("no commands may follow a terminal command (CompleteWorkflow/FailWorkflow)");
            }
            events.add(toEvent(state, command));
            closed = command.isTerminal();
        }

        // Something happened while the worker was replaying (e.g. another activity finished). Its view of
        // history was stale, so it needs another workflow task to react; unless it just closed the workflow.
        if (!closed && state.hasEventsUnseenByWorkflowTask()) {
            events.add(new WorkflowTaskScheduled());
        }
        return events;
    }

    /**
     * Records an activity's final outcome. Schedules a workflow task so the workflow can react, unless one
     * is already open: a scheduled one will see this event when polled; a started one gets a follow-up
     * when it completes (via {@link WorkflowState#hasEventsUnseenByWorkflowTask()}).
     */
    public static List<HistoryEvent> recordActivityOutcome(WorkflowState state, HistoryEvent outcome) {
        if (state.workflowTask().isPresent()) {
            return List.of(outcome);
        }
        return List.of(outcome, new WorkflowTaskScheduled());
    }

    /** The worker reported an error in workflow code; record it and try again (with backoff, see EventStore). */
    public static List<HistoryEvent> failWorkflowTask(WorkflowState state, Failure failure) {
        WorkflowTaskState task = requireStartedTask(state);
        return List.of(new WorkflowTaskFailed(task.scheduledSeq(), task.startedSeq(), failure),
                new WorkflowTaskScheduled());
    }

    /** The worker's lease expired (it likely crashed). Replay makes handing the task to another worker safe. */
    public static List<HistoryEvent> timeOutWorkflowTask(WorkflowState state) {
        WorkflowTaskState task = requireStartedTask(state);
        return List.of(new WorkflowTaskTimedOut(task.scheduledSeq(), task.startedSeq()), new WorkflowTaskScheduled());
    }

    private static HistoryEvent toEvent(WorkflowState state, Command command) {
        return switch (command) {
            case ScheduleActivity c -> new ActivityTaskScheduled(c.activitySeq(), c.activityType(),
                    c.taskQueue() != null ? c.taskQueue() : state.taskQueue(), c.input(), c.options());
            case CompleteWorkflow c -> new WorkflowExecutionCompleted(c.result());
            case FailWorkflow c -> new WorkflowExecutionFailed(c.failure());
        };
    }

    private static WorkflowTaskState requireStartedTask(WorkflowState state) {
        return state.workflowTask()
                .filter(WorkflowTaskState::isStarted)
                .orElseThrow(() -> new IllegalStateException("workflow has no started workflow task"));
    }
}
