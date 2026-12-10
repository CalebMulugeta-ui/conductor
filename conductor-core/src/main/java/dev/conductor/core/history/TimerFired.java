package dev.conductor.core.history;

import static dev.conductor.core.Require.positive;

/** The timer scanner found the timer due. Not a command: it can arrive at any point while running. */
public record TimerFired(long timerSeq) implements HistoryEvent {
    public TimerFired {
        positive(timerSeq, "timerSeq");
    }
}
