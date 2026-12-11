package dev.conductor.server.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.conductor.core.ActivityOptions;
import dev.conductor.core.Failure;
import dev.conductor.core.Payload;
import dev.conductor.core.RetryPolicy;
import dev.conductor.core.history.ActivityTaskCompleted;
import dev.conductor.core.history.ActivityTaskFailed;
import dev.conductor.core.history.ActivityTaskScheduled;
import dev.conductor.core.history.ActivityTaskTimedOut;
import dev.conductor.core.history.HistoryEvent;
import dev.conductor.core.history.SignalReceived;
import dev.conductor.core.history.TimeoutType;
import dev.conductor.core.history.TimerCanceled;
import dev.conductor.core.history.TimerFired;
import dev.conductor.core.history.TimerStarted;
import dev.conductor.core.history.WorkflowExecutionCompleted;
import dev.conductor.core.history.WorkflowExecutionFailed;
import dev.conductor.core.history.WorkflowExecutionStarted;
import dev.conductor.core.history.WorkflowTaskCompleted;
import dev.conductor.core.history.WorkflowTaskFailed;
import dev.conductor.core.history.WorkflowTaskScheduled;
import dev.conductor.core.history.WorkflowTaskStarted;
import dev.conductor.core.history.WorkflowTaskTimedOut;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class EventCodecTest {

    private static final Payload INPUT = new Payload("{\"topic\":\"agents\",\"depth\":2}");
    private static final Failure FAILURE = new Failure("TimeoutError", "LLM took too long");

    private final ObjectMapper mapper = new ObjectMapper();
    private final EventCodec codec = new EventCodec();
    private static final ActivityOptions OPTIONS = new ActivityOptions(Duration.ofSeconds(30),
            Duration.ofSeconds(5), Duration.ofMinutes(10),
            new RetryPolicy(Duration.ofMillis(200), 1.5, Duration.ofSeconds(20), 4, List.of("BadInput")));

    /** One sample of every event type. {@link #samplesCoverEveryEventType} keeps this list complete. */
    static List<HistoryEvent> samples() {
        return List.of(
                new WorkflowExecutionStarted("Research", "q", INPUT),
                new WorkflowExecutionStarted("Research", "q", null),
                new WorkflowTaskScheduled(),
                new WorkflowTaskStarted(2, "worker-1"),
                new WorkflowTaskCompleted(2, 3),
                new WorkflowTaskFailed(2, 3, FAILURE),
                new WorkflowTaskTimedOut(2, 3),
                new ActivityTaskScheduled(1, "callLlm", "q", INPUT, OPTIONS),
                new ActivityTaskScheduled(2, "callLlm", "q", null, ActivityOptions.defaults()),
                new ActivityTaskCompleted(5, new Payload("[1,2,3]"), 2),
                new ActivityTaskFailed(5, FAILURE, 3),
                new ActivityTaskTimedOut(5, TimeoutType.HEARTBEAT),
                new TimerStarted(2, Duration.ofHours(24)),
                new TimerFired(2),
                new TimerCanceled(2),
                new SignalReceived("approve", new Payload("{\"approver\":\"dana\"}"), "click-1"),
                new SignalReceived("approve", null, null),
                new WorkflowExecutionCompleted(new Payload("\"done\"")),
                new WorkflowExecutionFailed(FAILURE));
    }

    @Test
    void samplesCoverEveryEventType() {
        List<Class<?>> sampled = samples().stream().<Class<?>>map(Object::getClass).distinct().toList();

        assertThat(sampled).containsExactlyInAnyOrder(HistoryEvent.class.getPermittedSubclasses());
    }

    @ParameterizedTest
    @MethodSource("samples")
    void everyEventRoundTrips(HistoryEvent event) {
        String json = codec.toJson(event);

        assertThat(codec.fromJson(event.eventType(), json)).isEqualTo(event);
    }

    @Test
    void payloadIsStoredAsNestedJsonNotAnEscapedString() throws Exception {
        JsonNode node = mapper.readTree(codec.toJson(new WorkflowExecutionStarted("Research", "q", INPUT)));

        // Nested object, so it's queryable in Postgres: attributes->'input'->>'topic'
        assertThat(node.get("input").isObject()).isTrue();
        assertThat(node.get("input").get("topic").asText()).isEqualTo("agents");
    }

    @Test
    void traceContextRoundTripsAndOldStartEventsWithoutItStillDecode() {
        var started = new WorkflowExecutionStarted("Research", "q", INPUT,
                java.util.Map.of("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"));
        assertThat(codec.fromJson("WorkflowExecutionStarted", codec.toJson(started))).isEqualTo(started);

        // Histories written before M7 have no traceContext: they must stay readable forever.
        HistoryEvent old = codec.fromJson("WorkflowExecutionStarted",
                "{\"workflowType\":\"Research\",\"taskQueue\":\"q\",\"input\":null}");
        assertThat(((WorkflowExecutionStarted) old).traceContext()).isEmpty();
    }

    @Test
    void derivedPropertiesAreNotSerialized() throws Exception {
        JsonNode node = mapper.readTree(codec.toJson(new ActivityTaskScheduled(1, "callLlm", "q", INPUT, OPTIONS)));

        assertThat(node.has("commandEvent")).isFalse();
        assertThat(node.has("eventType")).isFalse();
    }

    @Test
    void durationsAreStoredAsIso8601() throws Exception {
        JsonNode options = mapper.readTree(codec.toJson(new ActivityTaskScheduled(1, "a", "q", null, OPTIONS)))
                .get("options");

        assertThat(options.get("startToCloseTimeout").asText()).isEqualTo("PT30S");
        assertThat(options.get("retryPolicy").get("initialInterval").asText()).isEqualTo("PT0.2S");
        assertThat(options.has("initialLease")).isFalse();
    }

    @Test
    void unknownEventTypeIsRejected() {
        assertThatThrownBy(() -> codec.fromJson("NoSuchEvent", "{}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("NoSuchEvent");
    }

    @Test
    void eventTypeNamesAreTheSimpleClassNames() {
        assertThat(Arrays.stream(HistoryEvent.class.getPermittedSubclasses()).map(Class::getSimpleName))
                .contains("WorkflowExecutionStarted", "ActivityTaskCompleted");
    }
}
