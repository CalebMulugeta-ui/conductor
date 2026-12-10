package dev.conductor.core.command;

import dev.conductor.core.Failure;
import java.util.Objects;

public record FailWorkflow(Failure failure) implements Command {
    public FailWorkflow {
        Objects.requireNonNull(failure, "failure");
    }

    @Override
    public boolean isTerminal() {
        return true;
    }
}
