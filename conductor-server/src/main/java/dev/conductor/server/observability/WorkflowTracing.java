package dev.conductor.server.observability;

import dev.conductor.core.history.HistoryEvent;
import dev.conductor.core.history.WorkflowExecutionCompleted;
import dev.conductor.core.history.WorkflowExecutionFailed;
import io.micrometer.tracing.Link;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;

/**
 * Distributed tracing for workflows (SPEC §8): one workflow, one trace, however long it runs and however
 * many processes take part.
 *
 * <p>A request trace normally ends when the request does. A workflow outlives every request, so its
 * trace context is <i>stored</i>: the start opens a span, and its context (W3C {@code traceparent}) is
 * recorded in {@code WorkflowExecutionStarted} and copied onto every task. Later steps, on any node or
 * worker, days later, parent their spans to it:
 * <pre>
 *   [client request] → start &lt;Type&gt;  ← stored in history
 *                       ├─ workflow &lt;Type&gt;        (worker: each workflow task)
 *                       ├─ activity &lt;type&gt;        (worker: each attempt, retries included)
 *                       └─ ActivityTaskCompleted …  (engine: each transition that appended events)
 * </pre>
 * Spans are flat under the start span rather than nested by causality: simple, and the timeline in a
 * trace viewer already shows the order. Sampling is decided once, at the start (the stored context carries
 * the sampled flag, and children follow it), so a workflow is traced completely or not at all.
 *
 * <p>Uses Micrometer Tracing's API (implemented by OpenTelemetry here). The {@link ObjectProvider}s fall
 * back to no-ops when tracing is switched off, e.g. in tests that don't opt in.
 */
@Component
public class WorkflowTracing {

    private final Tracer tracer;
    private final Propagator propagator;

    public WorkflowTracing(ObjectProvider<Tracer> tracer, ObjectProvider<Propagator> propagator) {
        this.tracer = tracer.getIfAvailable(() -> Tracer.NOOP);
        this.propagator = propagator.getIfAvailable(() -> Propagator.NOOP);
    }

    /**
     * Runs a workflow start inside a {@code start <workflowType>} span (a child of the current request's
     * span, if the client sent a trace context; otherwise a new trace). The action receives the context to
     * store; it is empty if tracing is off.
     */
    public <T> T inStartSpan(String workflowId, String workflowType, Function<Map<String, String>, T> start) {
        Span span = tracer.nextSpan().name("start " + workflowType)
                .tag("conductor.workflow_id", workflowId)
                .tag("conductor.workflow_type", workflowType)
                .start();
        try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
            Map<String, String> context = new HashMap<>();
            propagator.inject(span.context(), context, Map::put);
            return start.apply(context);
        } catch (RuntimeException e) {
            span.error(e);
            throw e;
        } finally {
            span.end();
        }
    }

    /**
     * Runs {@code append} inside a span for one transition, parented to the workflow's stored context.
     * The span is created only now, once we know the transition appends events (empty transitions, such as
     * a scanner finding nothing to do, aren't worth a span), and backdated to {@code startedAt} so it
     * covers the lock wait and the replay too.
     *
     * <p>Named after what happened: the closing event if the workflow closed, otherwise the first event.
     * Event types are a fixed set, so span names stay low-cardinality. If a traced request caused the
     * transition (e.g. a signal from a traced client), the span links to it: the parent stays the workflow,
     * so a workflow is always exactly one trace.
     */
    public <T> T inTransitionSpan(String workflowId, Map<String, String> workflowContext, Instant startedAt,
                                  List<HistoryEvent> events, Supplier<T> append) {
        if (workflowContext.isEmpty() || events.isEmpty()) {
            return append.get(); // workflow wasn't traced (or started before M7), or nothing happened
        }
        Span.Builder builder = propagator.extract(workflowContext, Map::get)
                .name(spanName(events))
                .tag("conductor.workflow_id", workflowId)
                .tag("conductor.events", events.stream().map(HistoryEvent::eventType).collect(Collectors.joining(",")))
                .startTimestamp(TimeUnit.SECONDS.toMicros(startedAt.getEpochSecond())
                        + TimeUnit.NANOSECONDS.toMicros(startedAt.getNano()), TimeUnit.MICROSECONDS);
        Span caller = tracer.currentSpan();
        if (caller != null) {
            builder.addLink(new Link(caller));
        }
        Span span = builder.start();
        try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
            return append.get();
        } catch (RuntimeException e) {
            span.error(e);
            throw e;
        } finally {
            span.end();
        }
    }

    /**
     * The trace id in a stored W3C context ({@code 00-<trace id>-<span id>-<flags>}), or null. Used to tag
     * log lines with the workflow's trace even when no span is active (e.g. while a transition decides).
     */
    public static String traceId(Map<String, String> workflowContext) {
        String traceparent = workflowContext.get("traceparent");
        if (traceparent == null) {
            return null;
        }
        String[] parts = traceparent.split("-");
        return parts.length == 4 ? parts[1] : null;
    }

    private static String spanName(List<HistoryEvent> events) {
        return events.stream()
                .filter(e -> e instanceof WorkflowExecutionCompleted || e instanceof WorkflowExecutionFailed)
                .findFirst()
                .orElse(events.getFirst())
                .eventType();
    }
}
