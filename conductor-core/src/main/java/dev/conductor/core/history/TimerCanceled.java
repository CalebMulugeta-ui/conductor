package dev.conductor.core.history;

import static dev.conductor.core.Require.positive;

/** Produced by a {@code CancelTimer} command, e.g. when a signal wins the race against its timeout. */
public record TimerCanceled(long timerSeq) implements HistoryEvent {
    public TimerCanceled {
        positive(timerSeq, "timerSeq");
    }

    @Override
    public boolean isCommandEvent() {
        return true;
    }
}
