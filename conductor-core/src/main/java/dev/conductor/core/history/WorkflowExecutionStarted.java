package dev.conductor.core.history;

import static dev.conductor.core.Require.nonBlank;

import dev.conductor.core.Payload;
import java.util.Map;

/**
 * Always event 1. {@code input} may be null (workflow takes no input).
 *
 * <p>{@code traceContext} is the distributed-tracing context of the workflow's start, as propagation
 * headers (W3C {@code traceparent}/{@code tracestate}). Every later step of the workflow, on any engine node
 * or worker and however many days later, joins this trace (SPEC §8). Storing it in history is what lets a
 * trace outlive the request that started it. Core treats it as opaque strings: it has no tracing
 * dependency. Empty when the start wasn't traced, and in histories written before M7.
 */
public record WorkflowExecutionStarted(String workflowType, String taskQueue, Payload input,
                                       Map<String, String> traceContext) implements HistoryEvent {
    public WorkflowExecutionStarted {
        nonBlank(workflowType, "workflowType");
        nonBlank(taskQueue, "taskQueue");
        traceContext = traceContext == null ? Map.of() : Map.copyOf(traceContext);
    }

    public WorkflowExecutionStarted(String workflowType, String taskQueue, Payload input) {
        this(workflowType, taskQueue, input, Map.of());
    }
}
