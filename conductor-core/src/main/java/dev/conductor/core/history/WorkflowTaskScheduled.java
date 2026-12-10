package dev.conductor.core.history;

/** The workflow needs to make progress; a workflow task is now available to poll. */
public record WorkflowTaskScheduled() implements HistoryEvent {
}
