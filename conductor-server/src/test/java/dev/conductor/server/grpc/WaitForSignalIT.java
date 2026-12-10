package dev.conductor.server.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.JsonNode;
import dev.conductor.core.WorkflowStatus;
import dev.conductor.core.check.HistoryInvariants;
import dev.conductor.core.history.TimerFired;
import dev.conductor.core.history.TimerStarted;
import dev.conductor.server.ReplayCheck;
import dev.conductor.server.workflow.StartWorkflowRequest;
import dev.conductor.testkit.TestWorker;
import dev.conductor.testkit.WorkflowFunction;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

/**
 * Human-in-the-loop end to end (SPEC §6.8): REST signal → engine → worker replay. Every history is also
 * checked by {@link ReplayCheck}: each recorded decision must be re-derived identically from the history
 * its worker saw, which is what "deterministic on replay" means.
 */
class WaitForSignalIT extends WorkerProtocolSupport {

    /** draft → wait for "approve" (timeout from the input) → publish(approval) or escalate(draft). */
    static final WorkflowFunction APPROVAL = (ctx, input) -> {
        long timeoutMs = Long.parseLong(input);
        String draft = ctx.executeActivity("draft", input);
        Optional<String> approval = ctx.waitForSignal("approve", Duration.ofMillis(timeoutMs));
        if (approval.isEmpty()) {
            return ctx.executeActivity("escalate", draft);
        }
        return ctx.executeActivity("publish", approval.get());
    };

    /** Each gate holds its activity until a test opens it; open by default. */
    private volatile CompletableFuture<Void> draftGate = CompletableFuture.completedFuture(null);
    private volatile CompletableFuture<Void> escalateGate = CompletableFuture.completedFuture(null);
    private TestWorker worker;

    @BeforeEach
    void startWorker() {
        worker = new TestWorker("localhost", grpcServer.port(), queue)
                .registerWorkflow("Approval", APPROVAL)
                .registerActivity("draft", (ctx, input) -> {
                    draftGate.get(10, TimeUnit.SECONDS);
                    return "\"draft\"";
                })
                .registerActivity("publish", (ctx, input) -> "{\"published\":" + input + "}")
                .registerActivity("escalate", (ctx, input) -> {
                    escalateGate.get(10, TimeUnit.SECONDS);
                    return "{\"escalated\":" + input + "}";
                })
                .start();
    }

    @AfterEach
    void stopWorker() {
        worker.close();
    }

    private String startApproval(long timeoutMs) {
        String id = "wf-" + UUID.randomUUID();
        workflows.start(new StartWorkflowRequest(id, "Approval", queue, new dev.conductor.core.Payload(
                String.valueOf(timeoutMs))));
        return id;
    }

    private ResponseEntity<JsonNode> signal(String workflowId, String payloadJson) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        return http.postForEntity("/api/v1/workflows/" + workflowId + "/signals/approve",
                new HttpEntity<>(payloadJson, headers), JsonNode.class);
    }

    private String awaitCompletion(String workflowId) {
        await().atMost(Duration.ofSeconds(15))
                .until(() -> workflows.get(workflowId).status() == WorkflowStatus.COMPLETED);
        assertThat(HistoryInvariants.violations(history(workflowId))).isEmpty();
        assertThat(ReplayCheck.mismatches(APPROVAL, workflowId, history(workflowId))).isEmpty();
        return workflows.get(workflowId).result().json();
    }

    @Test
    void signalSentBeforeTheWorkflowWaitsIsBufferedAndNoTimerIsNeeded() {
        draftGate = new CompletableFuture<>();
        String id = startApproval(3_600_000);
        await().until(() -> eventTypes(id).contains("ActivityTaskScheduled"));

        assertThat(signal(id, "{\"by\":\"dana\"}").getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        draftGate.complete(null);

        assertThat(awaitCompletion(id)).isEqualToIgnoringWhitespace("{\"published\":{\"by\":\"dana\"}}");
        assertThat(eventTypes(id)).doesNotContain("TimerStarted");
    }

    @Test
    void signalSentWhileTheWorkflowWaitsWakesItAndCancelsTheTimeout() {
        String id = startApproval(3_600_000);
        awaitEvent(id, TimerStarted.class);

        assertThat(signal(id, "\"yes\"").getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);

        assertThat(awaitCompletion(id)).isEqualToIgnoringWhitespace("{\"published\":\"yes\"}");
        assertThat(eventTypes(id)).contains("TimerCanceled").doesNotContain("TimerFired");
        assertThat(jdbc.sql("SELECT status FROM timers WHERE workflow_id = ?").param(id).query(String.class).single())
                .isEqualTo("CANCELED");
    }

    @Test
    void timeoutThatFiresFirstWinsEvenIfTheSignalArrivesBeforeTheWorkflowReacts() {
        escalateGate = new CompletableFuture<>();
        String id = startApproval(300);
        awaitEvent(id, TimerFired.class);
        await().until(() -> eventTypes(id).stream().filter("ActivityTaskScheduled"::equals).count() == 2);

        // The workflow is still running (escalate is held), so the late signal is accepted and recorded,
        // but it is after TimerFired in history, so no replay will ever choose it.
        assertThat(signal(id, "\"too late\"").getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        escalateGate.complete(null);

        assertThat(awaitCompletion(id)).isEqualToIgnoringWhitespace("{\"escalated\":\"draft\"}");
        assertThat(eventTypes(id)).contains("SignalReceived");
    }

    @Test
    void signalToAClosedWorkflowIsRejectedWith409() {
        String id = startApproval(100);
        awaitCompletion(id);

        ResponseEntity<JsonNode> response = signal(id, "\"after the fact\"");

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(response.getBody().get("title").asText()).isEqualTo("Workflow closed");
        assertThat(eventTypes(id)).doesNotContain("SignalReceived");
    }
}
