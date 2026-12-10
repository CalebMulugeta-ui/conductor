package dev.conductor.server.worker;

/** A workflow task returned commands the engine rejected. The task was recorded as failed. */
public class InvalidCommandException extends RuntimeException {
    public InvalidCommandException(String message) {
        super(message);
    }
}
