package dev.conductor.core.history;

import static dev.conductor.core.Require.positive;

import dev.conductor.core.Failure;
import java.util.Objects;

/**
 * Final failure: retries exhausted or a non-retryable error. Intermediate failed attempts are NOT
 * history events; they live on the task row (SPEC §4.3).
 */
public record ActivityTaskFailed(long scheduledSeq, Failure failure, int attempt) implements HistoryEvent {
    public ActivityTaskFailed {
        positive(scheduledSeq, "scheduledSeq");
        Objects.requireNonNull(failure, "failure");
        positive(attempt, "attempt");
    }
}
