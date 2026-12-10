package dev.conductor.core;

import java.time.Duration;
import java.util.Objects;

/**
 * Per-activity timeouts and retry policy (SPEC §6.4).
 *
 * @param startToCloseTimeout    max duration of a single attempt (required)
 * @param heartbeatTimeout       max gap between heartbeats; null = no heartbeat required
 * @param scheduleToCloseTimeout overall deadline across all attempts; null = none
 * @param retryPolicy            null = {@link RetryPolicy#DEFAULT}
 */
public record ActivityOptions(Duration startToCloseTimeout, Duration heartbeatTimeout,
                              Duration scheduleToCloseTimeout, RetryPolicy retryPolicy) {

    public ActivityOptions {
        Objects.requireNonNull(startToCloseTimeout, "startToCloseTimeout");
        requirePositive(startToCloseTimeout, "startToCloseTimeout");
        if (heartbeatTimeout != null) {
            requirePositive(heartbeatTimeout, "heartbeatTimeout");
        }
        if (scheduleToCloseTimeout != null) {
            requirePositive(scheduleToCloseTimeout, "scheduleToCloseTimeout");
        }
        retryPolicy = retryPolicy == null ? RetryPolicy.DEFAULT : retryPolicy;
    }

    public static ActivityOptions defaults() {
        return new ActivityOptions(Duration.ofSeconds(60), null, null, RetryPolicy.DEFAULT);
    }

    /**
     * How long a worker's lease lasts when it picks up an attempt: the start-to-close timeout, or the
     * heartbeat timeout if that is shorter (each heartbeat then extends the lease).
     */
    public Duration initialLease() {
        if (heartbeatTimeout != null && heartbeatTimeout.compareTo(startToCloseTimeout) < 0) {
            return heartbeatTimeout;
        }
        return startToCloseTimeout;
    }

    private static void requirePositive(Duration d, String name) {
        if (d.isZero() || d.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive, was " + d);
        }
    }
}
