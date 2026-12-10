package dev.conductor.core.state;

import java.time.Duration;

/** A timer that has started and has neither fired nor been canceled. */
public record OpenTimer(long timerSeq, long startedSeq, Duration duration) {
}
