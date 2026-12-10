package dev.conductor.core.history;

import static dev.conductor.core.Require.positive;

/** The worker's lease on the workflow task expired (it probably crashed). Replay makes a retry safe. */
public record WorkflowTaskTimedOut(long scheduledSeq, long startedSeq) implements HistoryEvent {
    public WorkflowTaskTimedOut {
        positive(scheduledSeq, "scheduledSeq");
        positive(startedSeq, "startedSeq");
    }
}
