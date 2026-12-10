package dev.conductor.core.history;

import dev.conductor.core.Failure;
import java.util.Objects;

/** Terminal. Produced by a {@code FailWorkflow} command. */
public record WorkflowExecutionFailed(Failure failure) implements HistoryEvent {
    public WorkflowExecutionFailed {
        Objects.requireNonNull(failure, "failure");
    }

    @Override
    public boolean isCommandEvent() {
        return true;
    }
}
