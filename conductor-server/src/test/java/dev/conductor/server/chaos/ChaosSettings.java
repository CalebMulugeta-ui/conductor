package dev.conductor.server.chaos;

import dev.conductor.proto.v1.ActivityOptions;
import dev.conductor.proto.v1.RetryPolicy;
import java.time.Duration;
import java.util.Map;

/** Shared engine and activity settings for crash tests: short timeouts so recovery takes seconds. */
final class ChaosSettings {

    private ChaosSettings() {
    }

    static final Map<String, String> ENGINE = Map.of(
            "conductor.workflow-task.timeout", "1s",
            "conductor.workflow-task.retry-initial-interval", "100ms",
            "conductor.workflow-task.retry-maximum-interval", "1s",
            "conductor.reaper.interval", "100ms",
            "conductor.timers.interval", "100ms",
            "conductor.poll.long-poll-timeout", "5s",
            "conductor.poll.recheck-interval", "500ms");

    static ActivityOptions activity(Duration startToClose) {
        return ActivityOptions.newBuilder()
                .setStartToCloseTimeout(com.google.protobuf.Duration.newBuilder()
                        .setSeconds(startToClose.toSeconds()).setNanos(startToClose.toNanosPart()))
                .setRetryPolicy(RetryPolicy.newBuilder()
                        .setInitialInterval(com.google.protobuf.Duration.newBuilder().setNanos(100_000_000))
                        .setBackoffCoefficient(2.0)
                        .setMaximumInterval(com.google.protobuf.Duration.newBuilder().setSeconds(1))
                        .setMaximumAttempts(0)) // unlimited: under chaos, nothing may give up
                .build();
    }
}
