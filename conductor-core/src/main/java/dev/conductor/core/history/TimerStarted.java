package dev.conductor.core.history;

import static dev.conductor.core.Require.positive;

import java.time.Duration;

/**
 * Produced by a {@code StartTimer} command (e.g. {@code sleep(1 day)}, or a wait-for-signal timeout).
 *
 * <p>Records the duration, not an absolute fire time: the fire time is this event's recorded (database)
 * time plus the duration. That keeps deciders free of clocks, and the fire time still follows from history
 * alone. {@code timerSeq} is the SDK's command counter, the same one activities use.
 */
public record TimerStarted(long timerSeq, Duration duration) implements HistoryEvent {
    public TimerStarted {
        positive(timerSeq, "timerSeq");
        positive(duration, "duration");
    }

    @Override
    public boolean isCommandEvent() {
        return true;
    }
}
