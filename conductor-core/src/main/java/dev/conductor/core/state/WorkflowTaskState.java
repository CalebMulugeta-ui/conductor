package dev.conductor.core.state;

/**
 * The single open workflow task, if any. {@code startedSeq} is null while it is scheduled but not
 * yet picked up by a worker.
 */
public record WorkflowTaskState(long scheduledSeq, Long startedSeq) {
    public boolean isStarted() {
        return startedSeq != null;
    }
}
