package dev.conductor.core.history;

import static dev.conductor.core.Require.positive;

import dev.conductor.core.Failure;
import java.util.Objects;

/** The worker reported an error running workflow code (e.g. a non-determinism error). */
public record WorkflowTaskFailed(long scheduledSeq, long startedSeq, Failure failure) implements HistoryEvent {
    public WorkflowTaskFailed {
        positive(scheduledSeq, "scheduledSeq");
        positive(startedSeq, "startedSeq");
        Objects.requireNonNull(failure, "failure");
    }
}
