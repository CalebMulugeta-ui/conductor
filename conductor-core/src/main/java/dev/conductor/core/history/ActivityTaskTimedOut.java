package dev.conductor.core.history;

import static dev.conductor.core.Require.positive;

import java.util.Objects;

/** The activity ran out of time with no retries left (or its schedule-to-close deadline passed). */
public record ActivityTaskTimedOut(long scheduledSeq, TimeoutType timeoutType) implements HistoryEvent {
    public ActivityTaskTimedOut {
        positive(scheduledSeq, "scheduledSeq");
        Objects.requireNonNull(timeoutType, "timeoutType");
    }
}
