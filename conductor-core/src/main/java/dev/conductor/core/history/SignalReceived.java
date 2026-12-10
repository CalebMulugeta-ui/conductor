package dev.conductor.core.history;

import static dev.conductor.core.Require.nonBlank;

import dev.conductor.core.Payload;

/**
 * An external signal (e.g. a human approval) delivered through the REST API. Signals are buffered in
 * history: one that arrives before the workflow waits for it is not lost, because the SDK looks for it
 * in history when the wait is reached.
 *
 * @param payload   optional JSON sent with the signal
 * @param requestId optional client idempotency key; a retried request with the same id is recorded once
 */
public record SignalReceived(String signalName, Payload payload, String requestId) implements HistoryEvent {
    public SignalReceived {
        nonBlank(signalName, "signalName");
    }
}
