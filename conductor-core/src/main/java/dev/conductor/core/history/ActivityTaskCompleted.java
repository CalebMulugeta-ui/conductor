package dev.conductor.core.history;

import static dev.conductor.core.Require.positive;

import dev.conductor.core.Payload;

/** Final success of the activity scheduled at {@code scheduledSeq}, on attempt {@code attempt}. */
public record ActivityTaskCompleted(long scheduledSeq, Payload result, int attempt) implements HistoryEvent {
    public ActivityTaskCompleted {
        positive(scheduledSeq, "scheduledSeq");
        positive(attempt, "attempt");
    }
}
