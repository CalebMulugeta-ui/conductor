package dev.conductor.core.state;

import dev.conductor.core.Payload;

/** An activity that has been scheduled and has no final outcome yet. */
public record ScheduledActivity(long scheduledSeq, long activitySeq, String activityType, String taskQueue,
                                Payload input) {
}
