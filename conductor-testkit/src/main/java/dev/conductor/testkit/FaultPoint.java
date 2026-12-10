package dev.conductor.testkit;

/** The moments at which a fault-injection test can kill a worker (SPEC §11, M3). */
public enum FaultPoint {
    /** Holding a workflow-task lease, before replaying or responding. The engine sees a workflow-task timeout. */
    WORKFLOW_TASK_RECEIVED,
    /** Holding an activity lease, before running the activity. No side effect has happened. */
    ACTIVITY_RECEIVED,
    /**
     * The activity ran (its side effect happened) but CompleteActivityTask was never sent. The worst case:
     * the engine can't tell this apart from ACTIVITY_RECEIVED, so the activity runs again.
     */
    ACTIVITY_EXECUTED
}
