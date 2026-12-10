package dev.conductor.server.worker;

/** The caller's lease is gone: the task expired and was re-leased, or already finished. Maps to FAILED_PRECONDITION. */
public class StaleLeaseException extends RuntimeException {
    public StaleLeaseException(long taskId) {
        super("lease on task " + taskId + " is no longer held by this worker");
    }
}
