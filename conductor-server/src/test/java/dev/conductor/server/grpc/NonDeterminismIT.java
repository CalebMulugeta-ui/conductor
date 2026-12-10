package dev.conductor.server.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.conductor.core.WorkflowStatus;
import dev.conductor.core.history.ActivityTaskScheduled;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.WorkflowTaskFailed;
import dev.conductor.proto.v1.CompleteActivityTaskRequest;
import dev.conductor.server.workflow.StartWorkflowRequest;
import dev.conductor.testkit.TestWorker;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * SPEC §6.5: changing workflow code under an in-flight execution must block it loudly, not corrupt it.
 */
class NonDeterminismIT extends WorkerProtocolSupport {

    @Test
    void changedWorkflowCodeBlocksTheWorkflowUntilFixedCodeIsDeployed() {
        // v1 of "Order" (charge, then ship) ran as far as completing "charge". Driven by hand so the
        // history is exactly that when the v2 worker shows up.
        String id = "wf-" + UUID.randomUUID();
        workflows.start(new StartWorkflowRequest(id, "Order", queue, null));
        completeWorkflowTask(pollWorkflowTask().getTaskToken(), scheduleActivity(1, "charge", null));
        stub().completeActivityTask(CompleteActivityTaskRequest.newBuilder()
                .setTaskToken(pollActivityTask().getTaskToken()).setResult(payload("\"receipt-1\"")).build());

        // v2 reorders the steps: "refund" where history recorded "charge".
        WorkflowTaskFailed failure;
        try (TestWorker v2 = new TestWorker("localhost", grpcServer.port(), queue)
                .registerWorkflow("Order", (ctx, input) -> {
                    ctx.executeActivity("refund", input);
                    return ctx.executeActivity("ship", input);
                })
                .start()) {
            failure = awaitEvent(id, WorkflowTaskFailed.class);
        }

        assertThat(failure.failure().type()).isEqualTo("NonDeterminismError");
        assertThat(failure.failure().message()).contains("'charge'").contains("'refund'");
        assertThat(workflows.get(id).status()).as("blocked, not failed").isEqualTo(WorkflowStatus.RUNNING);
        assertThat(history(id)).map(RecordedEvent::event).filteredOn(ActivityTaskScheduled.class::isInstance)
                .as("v2 scheduled nothing").hasSize(1);

        // Deploy fixed code (v1 again). The engine retries the workflow task with backoff, so it resumes.
        AtomicInteger charges = new AtomicInteger();
        try (TestWorker fixed = new TestWorker("localhost", grpcServer.port(), queue)
                .registerWorkflow("Order", (ctx, input) -> {
                    String receipt = ctx.executeActivity("charge", input);
                    return ctx.executeActivity("ship", receipt);
                })
                .registerActivity("charge", (ctx, input) -> {
                    charges.incrementAndGet();
                    return "\"receipt-2\"";
                })
                .registerActivity("ship", (ctx, input) -> "{\"shipped\":" + input + "}")
                .start()) {
            await().atMost(Duration.ofSeconds(20)).until(() -> workflows.get(id).status() == WorkflowStatus.COMPLETED);
        }

        assertThat(workflows.get(id).result().json())
                .as("jsonb normalizes whitespace").isEqualToIgnoringWhitespace("{\"shipped\":\"receipt-1\"}");
        assertThat(charges.get()).as("the recorded charge was replayed, not re-run").isZero();
    }
}
