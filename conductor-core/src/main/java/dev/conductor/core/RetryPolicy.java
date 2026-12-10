package dev.conductor.core;

import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * How an activity is retried after a failure or timeout (SPEC §6.4).
 *
 * <p>Delay after attempt n = min(maximumInterval, initialInterval * backoffCoefficient^(n-1)), then
 * multiplied by a random factor in [0.8, 1.2]. Exponential growth stops a struggling dependency (e.g. a
 * rate-limited LLM API) from being hammered; jitter stops thousands of activities that failed together
 * from retrying in the same instant (the "thundering herd").
 *
 * @param maximumAttempts total attempts including the first; 0 means unlimited
 */
public record RetryPolicy(Duration initialInterval, double backoffCoefficient, Duration maximumInterval,
                          int maximumAttempts, List<String> nonRetryableErrorTypes) {

    public static final RetryPolicy DEFAULT =
            new RetryPolicy(Duration.ofSeconds(1), 2.0, Duration.ofSeconds(100), 3, List.of());

    /** Fraction of the delay that jitter may add or remove. */
    public static final double JITTER = 0.2;

    public RetryPolicy {
        Objects.requireNonNull(initialInterval, "initialInterval");
        Objects.requireNonNull(maximumInterval, "maximumInterval");
        if (initialInterval.isZero() || initialInterval.isNegative()) {
            throw new IllegalArgumentException("initialInterval must be positive");
        }
        if (backoffCoefficient < 1.0) {
            throw new IllegalArgumentException("backoffCoefficient must be >= 1, was " + backoffCoefficient);
        }
        if (maximumInterval.compareTo(initialInterval) < 0) {
            throw new IllegalArgumentException("maximumInterval must be >= initialInterval");
        }
        if (maximumAttempts < 0) {
            throw new IllegalArgumentException("maximumAttempts must be >= 0 (0 = unlimited)");
        }
        nonRetryableErrorTypes = nonRetryableErrorTypes == null ? List.of() : List.copyOf(nonRetryableErrorTypes);
    }

    /** Whether to try again after {@code attemptJustFailed} failed with an error of {@code errorType}. */
    public boolean shouldRetry(int attemptJustFailed, String errorType) {
        if (nonRetryableErrorTypes.contains(errorType)) {
            return false;
        }
        return maximumAttempts == 0 || attemptJustFailed < maximumAttempts;
    }

    /**
     * Delay before the next attempt.
     *
     * @param random01 a uniform random number in [0, 1]; injected so tests are deterministic
     */
    public Duration delayAfter(int attemptJustFailed, double random01) {
        // Compute in double millis and cap before converting, so huge exponents can't overflow a long.
        double exponential = initialInterval.toMillis() * Math.pow(backoffCoefficient, attemptJustFailed - 1);
        double capped = Math.min(exponential, maximumInterval.toMillis());
        double jitterFactor = 1.0 + JITTER * (2.0 * random01 - 1.0);
        return Duration.ofMillis(Math.round(capped * jitterFactor));
    }
}
