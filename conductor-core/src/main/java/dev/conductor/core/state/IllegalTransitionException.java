package dev.conductor.core.state;

/**
 * An event that is not legal given the workflow's current state. Seeing this at runtime means a bug
 * (or a stale/duplicate request that slipped past fencing). It is never silently ignored, because
 * appending an illegal event would corrupt the history every future replay depends on.
 */
public class IllegalTransitionException extends RuntimeException {
    public IllegalTransitionException(String message) {
        super(message);
    }
}
