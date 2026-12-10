package dev.conductor.server.chaos;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.WorkflowExecutionStarted;
import dev.conductor.core.history.WorkflowTaskStarted;
import dev.conductor.server.PostgresTestcontainer;
import dev.conductor.testkit.TestWorker;
import dev.conductor.testkit.WorkflowFunction;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * A long-poll waiting on one engine node must wake up when work is committed through another node
 * (SPEC §5.2). Each node's in-memory notifier only hears about its own commits, so cross-node wake-ups go
 * through Postgres LISTEN/NOTIFY.
 *
 * <p>The poll recheck interval is 30s here, so the periodic fallback can't mask a missing wake-up: without
 * NOTIFY, the worker on node B would see a workflow started through node A only up to 30s later.
 */
class CrossNodeWakeupIT {

    private static final WorkflowFunction ONE_STEP = (ctx, input) -> ctx.executeActivity("step", input);

    private final String queue = "wake-" + UUID.randomUUID();
    private final EngineProcess nodeA = new EngineProcess(PostgresTestcontainer.startedInstance(), slowRecheck());
    private final EngineProcess nodeB = new EngineProcess(PostgresTestcontainer.startedInstance(), slowRecheck());
    private final WorkflowDb db = new WorkflowDb(PostgresTestcontainer.startedInstance());
    private TestWorker worker;

    @AfterEach
    void tearDown() {
        if (worker != null) {
            worker.close();
        }
        nodeA.close();
        nodeB.close();
    }

    @Test
    void aWorkflowStartedThroughOneNodeIsDispatchedPromptlyToAPollerWaitingOnAnother() throws Exception {
        try (var boot = Executors.newVirtualThreadPerTaskExecutor()) {
            List.of(nodeA, nodeB).stream().map(n -> CompletableFuture.supplyAsync(n::start, boot)).toList()
                    .forEach(CompletableFuture::join);
        }
        worker = new TestWorker("localhost", nodeB.grpcPort(), queue, Duration.ofSeconds(90))
                .registerWorkflow("OneStep", ONE_STEP)
                .registerActivity("step", (ctx, input) -> input)
                .start();
        // Deliberate pause: let the worker's polls reach their wait on node B, so the first start below
        // really has to wake a parked poll rather than be found by the poll's initial check.
        Thread.sleep(1_000);

        EngineClient viaNodeA = new EngineClient(nodeA);
        for (int i = 0; i < 5; i++) {
            String id = "wake-" + i + "-" + UUID.randomUUID();
            viaNodeA.startWorkflow(id, "OneStep", queue, String.valueOf(i));
            await().atMost(Duration.ofSeconds(10)).until(() -> db.countWithStatus(List.of(id), "COMPLETED") == 1);
            assertThat(dispatchLatency(id)).as("start on node A -> workflow task leased via node B")
                    .isLessThan(Duration.ofSeconds(2));
        }
    }

    /** Database time from WorkflowExecutionStarted to the first WorkflowTaskStarted. */
    private Duration dispatchLatency(String workflowId) {
        List<RecordedEvent> history = db.history(workflowId);
        RecordedEvent started = history.stream().filter(e -> e.event() instanceof WorkflowExecutionStarted)
                .findFirst().orElseThrow();
        RecordedEvent leased = history.stream().filter(e -> e.event() instanceof WorkflowTaskStarted)
                .findFirst().orElseThrow();
        return Duration.between(started.recordedAt(), leased.recordedAt());
    }

    private static Map<String, String> slowRecheck() {
        Map<String, String> settings = new HashMap<>(ChaosSettings.ENGINE);
        settings.put("conductor.poll.recheck-interval", "30s");
        settings.put("conductor.poll.long-poll-timeout", "60s");
        return settings;
    }
}
