package dev.conductor.testkit;

/**
 * Where a worker is when it asks the {@link FaultInjector} whether to crash.
 *
 * @param activityType null for workflow tasks
 * @param attempt the activity attempt; 0 for workflow tasks
 */
public record FaultSite(FaultPoint point, String workflowId, String activityType, int attempt) {
}
