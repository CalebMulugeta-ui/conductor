package dev.conductor.core.command;

import static dev.conductor.core.Require.positive;

import java.time.Duration;

/** Start a durable timer that fires {@code duration} after it is recorded (SPEC §6.7). */
public record StartTimer(long timerSeq, Duration duration) implements Command {
    public StartTimer {
        positive(timerSeq, "timerSeq");
        positive(duration, "duration");
    }
}
