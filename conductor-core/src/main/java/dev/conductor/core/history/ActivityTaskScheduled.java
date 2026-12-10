package dev.conductor.core.history;

import static dev.conductor.core.Require.nonBlank;
import static dev.conductor.core.Require.positive;

import dev.conductor.core.Payload;

/**
 * Produced by a {@code ScheduleActivity} command.
 *
 * <p>{@code activitySeq} is the SDK's deterministic command counter (1st activity call = 1, ...). On
 * replay the SDK matches its calls to history by this number, and it forms the activity's idempotency
 * key {@code "{workflowId}/{activitySeq}"}. Retry options and timeouts are added in M2.
 */
public record ActivityTaskScheduled(long activitySeq, String activityType, String taskQueue, Payload input)
        implements HistoryEvent {
    public ActivityTaskScheduled {
        positive(activitySeq, "activitySeq");
        nonBlank(activityType, "activityType");
        nonBlank(taskQueue, "taskQueue");
    }

    @Override
    public boolean isCommandEvent() {
        return true;
    }
}
