package dev.conductor.core.command;

/**
 * What a workflow task decided should happen next. A worker returns a list of commands when it completes
 * a workflow task; the engine validates them and turns each into a history event.
 * Commands are requests ("schedule this"); events are facts ("this was scheduled").
 */
public sealed interface Command permits ScheduleActivity, StartTimer, CancelTimer, CompleteWorkflow, FailWorkflow {

    /** Terminal commands close the workflow; nothing may follow them. */
    default boolean isTerminal() {
        return false;
    }
}
