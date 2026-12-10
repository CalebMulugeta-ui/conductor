package dev.conductor.server.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import dev.conductor.proto.v1.ActivityOptions;
import dev.conductor.testkit.ActivityFailedException;
import dev.conductor.testkit.NonRetryableException;
import dev.conductor.testkit.Saga;
import dev.conductor.testkit.TestWorker;
import dev.conductor.testkit.WorkflowFunction;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;

/**
 * Cross-language conformance (SPEC §7.4): the scenarios in conformance/scenarios.json, run with the Java testkit.
 * The Python SDK runs the same file (tests/integration/test_conformance.py); both must record identical
 * histories. Everything goes through the public REST API so both sides observe exactly the same JSON.
 */
class ConformanceIT extends WorkerProtocolSupport {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final ActivityOptions OPTIONS = ActivityOptions.newBuilder()
            .setStartToCloseTimeout(millis(60_000)).setRetryPolicy(retry(100, 3)).build();
    private static final List<String> ACTIVITY_TYPES = List.of(
            "fetch", "summarize", "publish", "wake", "reserve", "charge", "ship", "release", "refund");

    static final WorkflowFunction PIPELINE = (ctx, topic) ->
            ctx.executeActivity("summarize", ctx.executeActivity("fetch", topic, OPTIONS), OPTIONS);

    static final WorkflowFunction APPROVAL = (ctx, timeoutSeconds) -> {
        Optional<String> approver = ctx.waitForSignal("approve", Duration.ofSeconds(Long.parseLong(timeoutSeconds)));
        return approver.isEmpty() ? "\"timed_out\"" : ctx.executeActivity("publish", approver.get(), OPTIONS);
    };

    static final WorkflowFunction VOTES = (ctx, input) ->
            "[" + ctx.waitForSignal("vote") + "," + ctx.waitForSignal("vote") + "]";

    static final WorkflowFunction SLEEPY = (ctx, seconds) -> {
        ctx.sleep(Duration.ofSeconds(Long.parseLong(seconds)));
        return ctx.executeActivity("wake", seconds, OPTIONS);
    };

    static final WorkflowFunction ORDER = (ctx, order) -> {
        Saga saga = new Saga(ctx);
        try {
            ctx.executeActivity("reserve", order, OPTIONS);
            saga.addCompensation("release", order, OPTIONS);
            ctx.executeActivity("charge", order, OPTIONS);
            saga.addCompensation("refund", order, OPTIONS);
            return ctx.executeActivity("ship", order, OPTIONS);
        } catch (ActivityFailedException e) {
            saga.compensate();
            throw new NonRetryableException("OrderFailed", e.getMessage());
        }
    };

    private TestWorker worker;

    @AfterEach
    void stopWorker() {
        if (worker != null) {
            worker.close();
        }
    }

    static Stream<Named<JsonNode>> scenarios() throws IOException {
        // Failsafe runs with the module directory as the working directory.
        JsonNode spec = JSON.readTree(Path.of("..", "conformance", "scenarios.json").toFile());
        return StreamSupport.stream(spec.get("scenarios").spliterator(), false)
                .map(s -> Named.of(s.get("name").asText(), s));
    }

    @ParameterizedTest
    @MethodSource("scenarios")
    void historyMatchesTheSharedScenario(JsonNode scenario) {
        String id = start(scenario.get("workflow").asText(), scenario.get("input"));
        List<JsonNode> signals = scenario.has("signals") ? list(scenario.get("signals")) : List.of();
        signals.stream().filter(s -> s.get("when").asText().equals("beforeWorker")).forEach(s -> signal(id, s));

        worker = new TestWorker("localhost", grpcServer.port(), queue)
                .registerWorkflow("Pipeline", PIPELINE).registerWorkflow("Approval", APPROVAL)
                .registerWorkflow("Votes", VOTES).registerWorkflow("Sleepy", SLEEPY)
                .registerWorkflow("Order", ORDER);
        JsonNode scripts = scenario.path("activities");
        for (String type : ACTIVITY_TYPES) {
            JsonNode script = scripts.path(type);
            worker.registerActivity(type, (ctx, input) -> {
                if (script.has("nonRetryable")) {
                    throw new NonRetryableException(script.get("nonRetryable").asText(), type + " failed for good");
                }
                if (ctx.attempt() <= script.path("failAttempts").asInt(0)) {
                    throw new IllegalStateException(type + " is flaky (attempt " + ctx.attempt() + ")");
                }
                return "{\"by\":\"" + type + "\",\"from\":" + (input == null ? "null" : input) + "}";
            });
        }
        worker.start();

        signals.stream().filter(s -> s.get("when").asText().equals("afterTimerStarted")).forEach(s -> {
            await().atMost(Duration.ofSeconds(15)).until(() -> list(restHistory(id)).stream()
                    .anyMatch(e -> e.get("eventType").asText().equals("TimerStarted")));
            signal(id, s);
        });

        await().atMost(Duration.ofSeconds(20)).until(() -> !describe(id).get("status").asText().equals("RUNNING"));
        assertThat(trace(restHistory(id))).containsExactlyElementsOf(list(scenario.get("trace")).stream()
                .map(JsonNode::asText).toList());
        if (scenario.has("result")) {
            assertThat(describe(id).get("result")).isEqualTo(scenario.get("result"));
        }
    }

    /** The history in the scenario file's notation (see its description). Must match the Python trace(). */
    static List<String> trace(JsonNode history) {
        Map<Long, String> activityTypeAt = new HashMap<>();
        List<String> out = new ArrayList<>();
        for (JsonNode event : list(history)) {
            JsonNode a = event.get("attributes");
            switch (event.get("eventType").asText()) {
                case "ActivityTaskScheduled" -> {
                    activityTypeAt.put(event.get("seq").asLong(), a.get("activityType").asText());
                    out.add("schedule:" + a.get("activityType").asText());
                }
                case "ActivityTaskCompleted" -> out.add("complete:" + activityTypeAt.get(a.get("scheduledSeq").asLong())
                        + "#" + a.get("attempt").asInt());
                case "ActivityTaskFailed" -> out.add("fail:" + activityTypeAt.get(a.get("scheduledSeq").asLong())
                        + "#" + a.get("attempt").asInt() + ":" + a.get("failure").get("type").asText());
                case "ActivityTaskTimedOut" -> out.add("timeout:" + activityTypeAt.get(a.get("scheduledSeq").asLong())
                        + ":" + a.get("timeoutType").asText());
                case "TimerStarted" -> out.add("timer:" + a.get("duration").asText());
                case "TimerFired" -> out.add("fired");
                case "TimerCanceled" -> out.add("canceled");
                case "SignalReceived" -> out.add("signal:" + a.get("signalName").asText());
                case "WorkflowExecutionCompleted" -> out.add("completed");
                case "WorkflowExecutionFailed" -> out.add("failed:" + a.get("failure").get("type").asText());
                default -> { } // WorkflowTask* and WorkflowExecutionStarted are bookkeeping, not behavior
            }
        }
        return out;
    }

    private String start(String workflowType, JsonNode input) {
        ObjectNode body = JSON.createObjectNode().put("workflowType", workflowType).put("taskQueue", queue);
        if (input != null) {
            body.set("input", input);
        }
        return http.postForObject("/api/v1/workflows", json(body), JsonNode.class).get("workflowId").asText();
    }

    private void signal(String workflowId, JsonNode signal) {
        http.postForEntity("/api/v1/workflows/" + workflowId + "/signals/" + signal.get("name").asText(),
                json(signal.get("payload")), JsonNode.class);
    }

    private JsonNode describe(String workflowId) {
        return http.getForObject("/api/v1/workflows/" + workflowId, JsonNode.class);
    }

    private JsonNode restHistory(String workflowId) {
        return http.getForObject("/api/v1/workflows/" + workflowId + "/history", JsonNode.class).get("events");
    }

    private static HttpEntity<String> json(JsonNode body) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        return new HttpEntity<>(body.toString(), headers);
    }

    private static List<JsonNode> list(JsonNode array) {
        return StreamSupport.stream(array.spliterator(), false).toList();
    }
}
