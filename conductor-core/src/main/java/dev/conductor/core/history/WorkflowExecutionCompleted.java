package dev.conductor.core.history;

import dev.conductor.core.Payload;

/** Terminal. Produced by a {@code CompleteWorkflow} command. {@code result} may be null. */
public record WorkflowExecutionCompleted(Payload result) implements HistoryEvent {
    @Override
    public boolean isCommandEvent() {
        return true;
    }
}
