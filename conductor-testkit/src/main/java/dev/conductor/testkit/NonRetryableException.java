package dev.conductor.testkit;

/**
 * Thrown by an activity to fail permanently, skipping the retry policy (e.g. invalid input). The
 * {@code failureType} is what the workflow sees as {@link ActivityFailedException#failureType()}.
 */
public class NonRetryableException extends RuntimeException {
    private final String failureType;

    public NonRetryableException(String message) {
        this("NonRetryableException", message);
    }

    public NonRetryableException(String failureType, String message) {
        super(message);
        this.failureType = failureType;
    }

    public String failureType() {
        return failureType;
    }
}
