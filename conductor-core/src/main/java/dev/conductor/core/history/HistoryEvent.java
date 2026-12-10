package dev.conductor.core.history;

/**
 * One fact in a workflow's history. Events are immutable, past-tense facts ("ActivityTaskCompleted"),
 * never requests. The full ordered list of events IS the workflow's state; everything else is derived.
 *
 * <p>Sealed so the set of event types is closed: {@code WorkflowState}'s exhaustive switch fails to
 * compile if a new event type is added without handling it, and the server derives its serialization
 * registry from {@link Class#getPermittedSubclasses()}.
 *
 * <p>Events that reference earlier events do so by history seq (e.g. {@code scheduledSeq} is the seq
 * of the matching {@code *Scheduled} event), the same way Temporal uses "scheduled event IDs".
 */
public sealed interface HistoryEvent permits
        WorkflowExecutionStarted,
        WorkflowTaskScheduled,
        WorkflowTaskStarted,
        WorkflowTaskCompleted,
        WorkflowTaskFailed,
        WorkflowTaskTimedOut,
        ActivityTaskScheduled,
        ActivityTaskCompleted,
        ActivityTaskFailed,
        ActivityTaskTimedOut,
        TimerStarted,
        TimerFired,
        TimerCanceled,
        SignalReceived,
        WorkflowExecutionCompleted,
        WorkflowExecutionFailed {

    /** Stable name stored in the {@code event_type} column and shown in the history API. */
    default String eventType() {
        return getClass().getSimpleName();
    }

    /**
     * True for events produced by a workflow task's commands. They may only appear directly after
     * {@link WorkflowTaskCompleted} (or another command event in the same batch).
     */
    default boolean isCommandEvent() {
        return false;
    }
}
