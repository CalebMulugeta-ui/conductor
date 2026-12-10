package dev.conductor.core.history;

import static dev.conductor.core.Require.positive;

/** The worker returned commands. The events those commands produce follow immediately. */
public record WorkflowTaskCompleted(long scheduledSeq, long startedSeq) implements HistoryEvent {
    public WorkflowTaskCompleted {
        positive(scheduledSeq, "scheduledSeq");
        positive(startedSeq, "startedSeq");
    }
}
