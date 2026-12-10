package dev.conductor.server.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.conductor.core.WorkflowStatus;
import dev.conductor.proto.v1.ActivityOptions;
import dev.conductor.server.workflow.StartWorkflowRequest;
import dev.conductor.testkit.NonRetryableException;
import dev.conductor.testkit.TestWorker;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Workflows driven entirely by a real worker over gRPC: the M2 end-to-end acceptance test. */
class WorkerEndToEndIT extends WorkerProtocolSupport {

    private TestWorker worker;
    private final AtomicInteger flakyCalls = new AtomicInteger();

    @BeforeEach
    void startWorker() {
        ActivityOptions fastRetry = ActivityOptions.newBuilder().setRetryPolicy(retry(100, 3)).build();
        worker = new TestWorker("localhost", grpcServer.port(), queue)
                .registerWorkflow("Research", (ctx, input) -> {
                    String sources = ctx.executeActivity("search", input);
                    String draft = ctx.executeActivity("summarize", sources, fastRetry);
                    return ctx.executeActivity("publish", draft);
                })
                .registerWorkflow("Doomed", (ctx, input) -> ctx.executeActivity("reject", input))
                .registerActivity("search", (ctx, input) -> "\"sources about " + topic(input) + "\"")
                .registerActivity("summarize", (ctx, input) -> {
                    if (flakyCalls.incrementAndGet() == 1) {
                        throw new IllegalStateException("LLM overloaded"); // first call fails, retry succeeds
                    }
                    return "\"summary of " + input.replace("\"", "") + "\"";
                })
                .registerActivity("publish", (ctx, input) -> "{\"published\":" + input
                        + ",\"key\":\"" + ctx.idempotencyKey() + "\"}")
                .registerActivity("reject", (ctx, input) -> {
                    throw new NonRetryableException("invalid input");
                })
                .start();
    }

    @AfterEach
    void stopWorker() {
        worker.close();
    }

    private static String topic(String inputJson) {
        return inputJson.replaceAll(".*\"topic\":\\s*\"([^\"]+)\".*", "$1");
    }

    private String start(String type, String inputJson) {
        String id = "wf-" + UUID.randomUUID();
        workflows.start(new StartWorkflowRequest(id, type, queue,
                inputJson == null ? null : new dev.conductor.core.Payload(inputJson)));
        return id;
    }

    @Test
    void threeActivityWorkflowCompletesThroughTheWorkerProtocol() {
        String id = start("Research", "{\"topic\":\"agents\"}");

        await().atMost(Duration.ofSeconds(20)).until(() -> workflows.get(id).status() == WorkflowStatus.COMPLETED);

        assertThat(workflows.get(id).result().json())
                .contains("summary of sources about agents")
                .contains(id + "/3"); // idempotency key of the 3rd activity
        List<String> types = eventTypes(id);
        assertThat(types).filteredOn("ActivityTaskCompleted"::equals).hasSize(3);
        assertThat(types).filteredOn("WorkflowTaskCompleted"::equals).hasSize(4);
        assertThat(types).endsWith("WorkflowExecutionCompleted");
        assertThat(flakyCalls.get()).as("summarize ran twice: one failure, one retry").isEqualTo(2);
    }

    @Test
    void manyWorkflowsRunConcurrently() {
        flakyCalls.set(1); // disable the deliberate first failure
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            ids.add(start("Research", "{\"topic\":\"t" + i + "\"}"));
        }

        await().atMost(Duration.ofSeconds(30)).until(() ->
                ids.stream().allMatch(id -> workflows.get(id).status() == WorkflowStatus.COMPLETED));

        for (String id : ids) {
            assertThat(eventTypes(id)).filteredOn("WorkflowExecutionCompleted"::equals).hasSize(1);
        }
    }

    @Test
    void permanentActivityFailurePropagatesAndFailsTheWorkflow() {
        String id = start("Doomed", null);

        await().atMost(Duration.ofSeconds(20)).until(() -> workflows.get(id).status() == WorkflowStatus.FAILED);

        assertThat(workflows.get(id).failure().type()).isEqualTo("ActivityFailedException");
        assertThat(workflows.get(id).failure().message()).contains("invalid input");
    }
}
