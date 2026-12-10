package dev.conductor.testkit;

/**
 * Replayed workflow code did something different from what history recorded (SPEC §6.5), usually
 * because the code was changed while executions were in flight.
 *
 * <p>An {@code Error}, not an exception, so workflow code's own {@code catch (Exception e)} can't swallow
 * it. The worker reports it with FailWorkflowTask: the workflow stays blocked (not corrupted) and is
 * retried with backoff until fixed code is deployed.
 */
public final class NonDeterminismError extends Error {
    public NonDeterminismError(String message) {
        super(message);
    }
}
