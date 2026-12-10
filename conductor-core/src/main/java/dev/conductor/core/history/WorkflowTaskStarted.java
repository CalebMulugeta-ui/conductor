package dev.conductor.core.history;

import static dev.conductor.core.Require.positive;

/** A worker leased the workflow task scheduled at {@code scheduledSeq}. */
public record WorkflowTaskStarted(long scheduledSeq, String workerIdentity) implements HistoryEvent {
    public WorkflowTaskStarted {
        positive(scheduledSeq, "scheduledSeq");
    }
}
