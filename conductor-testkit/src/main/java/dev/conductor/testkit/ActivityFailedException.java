package dev.conductor.testkit;

/** Surfaced inside workflow code when an activity finally failed or timed out (retries exhausted). */
public class ActivityFailedException extends RuntimeException {
    private final String failureType;

    public ActivityFailedException(String failureType, String message) {
        super(failureType + ": " + message);
        this.failureType = failureType;
    }

    public String failureType() {
        return failureType;
    }
}
