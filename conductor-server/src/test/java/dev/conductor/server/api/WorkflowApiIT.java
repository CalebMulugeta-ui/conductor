package dev.conductor.server.api;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import dev.conductor.server.PostgresTestcontainer;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

/** Full stack over real HTTP and real Postgres: the path a client actually takes. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(PostgresTestcontainer.class)
class WorkflowApiIT {

    @Autowired
    TestRestTemplate http;

    @Test
    void startThenGetThenHistory() {
        String id = "wf-" + UUID.randomUUID();
        Map<String, Object> body = Map.of(
                "workflowId", id,
                "workflowType", "ResearchWorkflow",
                "taskQueue", "research",
                "input", Map.of("topic", "durable execution", "maxSources", 5));

        ResponseEntity<JsonNode> created = http.postForEntity("/api/v1/workflows", body, JsonNode.class);
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(created.getHeaders().getLocation()).hasPath("/api/v1/workflows/" + id);

        ResponseEntity<JsonNode> repeated = http.postForEntity("/api/v1/workflows", body, JsonNode.class);
        assertThat(repeated.getStatusCode()).isEqualTo(HttpStatus.OK);

        JsonNode execution = http.getForObject("/api/v1/workflows/" + id, JsonNode.class);
        assertThat(execution.get("status").asText()).isEqualTo("RUNNING");
        // Input survives the round trip through jsonb as structured JSON, not a string.
        assertThat(execution.get("input").get("topic").asText()).isEqualTo("durable execution");
        assertThat(execution.get("input").get("maxSources").asInt()).isEqualTo(5);

        JsonNode history = http.getForObject("/api/v1/workflows/" + id + "/history", JsonNode.class);
        assertThat(history.get("events")).hasSize(2);
        assertThat(history.get("events").get(0).get("eventType").asText()).isEqualTo("WorkflowExecutionStarted");
        assertThat(history.get("events").get(1).get("eventType").asText()).isEqualTo("WorkflowTaskScheduled");
    }

    @Test
    void unknownWorkflowIs404() {
        ResponseEntity<JsonNode> response =
                http.getForEntity("/api/v1/workflows/missing-" + UUID.randomUUID(), JsonNode.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(response.getBody().get("title").asText()).isEqualTo("Workflow not found");
    }
    @Test
    void signalIsRecordedInHistoryOnceEvenWhenTheClientRetries() {
        String id = "wf-" + UUID.randomUUID();
        http.postForEntity("/api/v1/workflows",
                Map.of("workflowId", id, "workflowType", "Approval", "taskQueue", "approvals"), JsonNode.class);
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("Idempotency-Key", "click-1");
        HttpEntity<String> approve = new HttpEntity<>("{\"approver\":\"dana\"}", headers);

        ResponseEntity<Void> first = http.postForEntity("/api/v1/workflows/" + id + "/signals/approve", approve, Void.class);
        ResponseEntity<Void> retry = http.postForEntity("/api/v1/workflows/" + id + "/signals/approve", approve, Void.class);

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(retry.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode events = http.getForObject("/api/v1/workflows/" + id + "/history", JsonNode.class).get("events");
        assertThat(events).hasSize(3);
        JsonNode signal = events.get(2);
        assertThat(signal.get("eventType").asText()).isEqualTo("SignalReceived");
        assertThat(signal.get("attributes").get("signalName").asText()).isEqualTo("approve");
        assertThat(signal.get("attributes").get("payload").get("approver").asText()).isEqualTo("dana");
        assertThat(signal.get("attributes").get("requestId").asText()).isEqualTo("click-1");
    }

    @Test
    void signalToAnUnknownWorkflowIs404() {
        ResponseEntity<JsonNode> response = http.postForEntity(
                "/api/v1/workflows/missing-" + UUID.randomUUID() + "/signals/approve", null, JsonNode.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }
}
