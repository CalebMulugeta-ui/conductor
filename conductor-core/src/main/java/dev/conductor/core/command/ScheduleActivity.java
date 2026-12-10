package dev.conductor.core.command;

import static dev.conductor.core.Require.nonBlank;
import static dev.conductor.core.Require.positive;

import dev.conductor.core.ActivityOptions;
import dev.conductor.core.Payload;

/** @param taskQueue null = the workflow's own task queue */
public record ScheduleActivity(long activitySeq, String activityType, String taskQueue, Payload input,
                               ActivityOptions options) implements Command {
    public ScheduleActivity {
        positive(activitySeq, "activitySeq");
        nonBlank(activityType, "activityType");
        options = options == null ? ActivityOptions.defaults() : options;
    }
}
