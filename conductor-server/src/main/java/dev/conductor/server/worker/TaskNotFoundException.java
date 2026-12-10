package dev.conductor.server.worker;

public class TaskNotFoundException extends RuntimeException {
    public TaskNotFoundException(long taskId) {
        super("no task " + taskId);
    }

    public TaskNotFoundException(String message) {
        super(message);
    }
}
