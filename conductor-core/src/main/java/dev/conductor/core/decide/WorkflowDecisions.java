package dev.conductor.core.decide;

import dev.conductor.core.Failure;
import dev.conductor.core.Payload;
import dev.conductor.core.command.CancelTimer;
import dev.conductor.core.command.Command;
import dev.conductor.core.command.CompleteWorkflow;
import dev.conductor.core.command.FailWorkflow;
import dev.conductor.core.command.ScheduleActivity;
import dev.conductor.core.command.StartTimer;
import dev.conductor.core.history.ActivityTaskScheduled;
import dev.conductor.core.history.HistoryEvent;
import dev.conductor.core.history.SignalReceived;
import dev.conductor.core.history.TimerCanceled;
import dev.conductor.core.history.TimerFired;
import dev.conductor.core.history.TimerStarted;
import dev.conductor.core.history.WorkflowExecutionCompleted;
import dev.conductor.core.history.WorkflowExecutionFailed;
import dev.conductor.core.history.WorkflowTaskCompleted;
import dev.conductor.core.history.WorkflowTaskFailed;
import dev.conductor.core.history.WorkflowTaskScheduled;
import dev.conductor.core.history.WorkflowTaskTimedOut;
import dev.conductor.core.state.WorkflowState;
import dev.conductor.core.state.WorkflowTaskState;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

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
        Set<Long> timersStartedInBatch = new HashSet<>();
        for (Command command : commands) {
            if (closed) {
                throw new IllegalArgumentException("no commands may follow a terminal command (CompleteWorkflow/FailWorkflow)");
            }
            HistoryEvent event = toEvent(state, command, timersStartedInBatch);
            if (event != null) {
                events.add(event);
            }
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
        return wake(state, outcome);
    }

    /**
     * A due timer was found by the timer scanner. Returns no events if the timer is no longer open (another
     * scanner fired it first, it was canceled, or the workflow closed): firing is idempotent, so several
     * engine nodes can scan the same timers without coordinating.
     */
    public static List<HistoryEvent> fireTimer(WorkflowState state, long timerSeq) {
        if (state.isClosed() || !state.openTimers().containsKey(timerSeq)) {
            return List.of();
        }
        return wake(state, new TimerFired(timerSeq));
    }

    /**
     * Records an external signal. A retried request with the same {@code requestId} records nothing (the
     * first delivery already happened), even if the workflow has closed since. Any other signal to a closed
     * workflow is an error the caller sees (409).
     */
    public static List<HistoryEvent> signal(WorkflowState state, String signalName, Payload payload,
                                            String requestId) {
        // Duplicate first: a retry of a signal that was delivered before the workflow closed succeeded, and
        // must not be reported as a 409.
        if (requestId != null && state.hasSignalRequestId(requestId)) {
            return List.of();
        }
        if (state.isClosed()) {
            throw new WorkflowClosedException(state.status());
        }
        return wake(state, new SignalReceived(signalName, payload, requestId));
    }

    /**
     * Appends an event the workflow must react to, plus a workflow task unless one is already open: a
     * scheduled one will see the event when polled; a started one gets a follow-up when it completes (via
     * {@link WorkflowState#hasEventsUnseenByWorkflowTask()}).
     */
    private static List<HistoryEvent> wake(WorkflowState state, HistoryEvent event) {
        if (state.workflowTask().isPresent()) {
            return List.of(event);
        }
        return List.of(event, new WorkflowTaskScheduled());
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

    /** Null = the command is valid but records nothing (a cancel for a timer that already fired). */
    private static HistoryEvent toEvent(WorkflowState state, Command command, Set<Long> timersStartedInBatch) {
        return switch (command) {
            case ScheduleActivity c -> new ActivityTaskScheduled(c.activitySeq(), c.activityType(),
                    c.taskQueue() != null ? c.taskQueue() : state.taskQueue(), c.input(), c.options());
            case StartTimer c -> {
                timersStartedInBatch.add(c.timerSeq());
                yield new TimerStarted(c.timerSeq(), c.duration());
            }
            case CancelTimer c -> {
                if (state.openTimers().containsKey(c.timerSeq()) || timersStartedInBatch.contains(c.timerSeq())) {
                    yield new TimerCanceled(c.timerSeq());
                }
                if (state.timerWasStarted(c.timerSeq())) {
                    // It fired while this workflow task was in flight. The worker's replay will see TimerFired
                    // and never send this cancel again, so dropping it keeps replay deterministic.
                    yield null;
                }
                throw new IllegalArgumentException("cannot cancel timer " + c.timerSeq() + ": timer "
                        + c.timerSeq() + " was never started");
            }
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
