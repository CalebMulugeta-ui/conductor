package dev.conductor.core;

import java.util.Objects;

/**
 * Why something failed. {@code type} is the error's class/category (e.g. {@code "RateLimitError"}),
 * used by retry policies to decide whether an error is retryable; {@code message} is for humans.
 */
public record Failure(String type, String message) {
    public Failure {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(message, "message");
    }
}
