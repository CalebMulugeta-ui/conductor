package dev.conductor.core.command;

import dev.conductor.core.Payload;

public record CompleteWorkflow(Payload result) implements Command {
    @Override
    public boolean isTerminal() {
        return true;
    }
}
