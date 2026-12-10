package dev.conductor.testkit;

/** Thrown by an activity to fail permanently, skipping the retry policy (e.g. invalid input). */
public class NonRetryableException extends RuntimeException {
    public NonRetryableException(String message) {
        super(message);
    }
}
