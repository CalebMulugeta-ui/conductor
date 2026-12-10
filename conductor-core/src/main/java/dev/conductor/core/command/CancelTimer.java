package dev.conductor.core.command;

import static dev.conductor.core.Require.positive;

/** Cancel a started timer, e.g. because the signal it was the timeout for arrived first. */
public record CancelTimer(long timerSeq) implements Command {
    public CancelTimer {
        positive(timerSeq, "timerSeq");
    }
}
