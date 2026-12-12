package dev.conductor.server.chaos;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.WorkflowExecutionStarted;
import dev.conductor.core.history.WorkflowTaskStarted;
import dev.conductor.proto.v1.Command;
import dev.conductor.proto.v1.CompleteWorkflowTaskRequest;
import dev.conductor.proto.v1.Payload;
import dev.conductor.proto.v1.PollActivityTaskRequest;
import dev.conductor.proto.v1.PollActivityTaskResponse;
import dev.conductor.proto.v1.PollWorkflowTaskRequest;
import dev.conductor.proto.v1.PollWorkflowTaskResponse;
import dev.conductor.proto.v1.ScheduleActivityCommand;
import dev.conductor.proto.v1.WorkerServiceGrpc;
import dev.conductor.server.PostgresTestcontainer;
import dev.conductor.testkit.TestWorker;
import dev.conductor.testkit.WorkflowFunction;
import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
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

    /**
     * Postgres delivers identical NOTIFYs from one transaction only once. A workflow task that schedules two
     * activities on one queue (e.g. the Python SDK's {@code gather}) therefore reaches other nodes as a single
     * wake-up. Each wake-up rouses one waiting poll (not all of them, which would be a thundering herd), so the
     * poll that leases a task must wake another in case there is more: without that hand-off, the second
     * activity would wait for the 30 s re-check.
     */
    @Test
    void twoActivitiesScheduledInOneTransactionAreBothDispatchedPromptlyToPollsOnAnotherNode() throws Exception {
        try (var boot = Executors.newVirtualThreadPerTaskExecutor()) {
            List.of(nodeA, nodeB).stream().map(n -> CompletableFuture.supplyAsync(n::start, boot)).toList()
                    .forEach(CompletableFuture::join);
        }
        ManagedChannel toA = ManagedChannelBuilder.forAddress("localhost", nodeA.grpcPort()).usePlaintext().build();
        ManagedChannel toB = ManagedChannelBuilder.forAddress("localhost", nodeB.grpcPort()).usePlaintext().build();
        try (var polls = Executors.newVirtualThreadPerTaskExecutor()) {
            var activityStub = WorkerServiceGrpc.newBlockingStub(toB);
            PollActivityTaskRequest poll = PollActivityTaskRequest.newBuilder()
                    .setTaskQueue(queue).setWorkerIdentity("poller-on-b").build();
            List<CompletableFuture<PollActivityTaskResponse>> waiting = List.of(
                    CompletableFuture.supplyAsync(() -> activityStub.withDeadlineAfter(60, TimeUnit.SECONDS)
                            .pollActivityTask(poll), polls),
                    CompletableFuture.supplyAsync(() -> activityStub.withDeadlineAfter(60, TimeUnit.SECONDS)
                            .pollActivityTask(poll), polls));
            // Deliberate pause: let both polls park on node B, so the tasks below must wake them.
            Thread.sleep(1_000);

            new EngineClient(nodeA).startWorkflow("fanout-" + UUID.randomUUID(), "FanOut", queue, "{}");
            var workflowStub = WorkerServiceGrpc.newBlockingStub(toA).withDeadlineAfter(30, TimeUnit.SECONDS);
            PollWorkflowTaskResponse task = workflowStub.pollWorkflowTask(PollWorkflowTaskRequest.newBuilder()
                    .setTaskQueue(queue).setWorkerIdentity("workflow-worker-on-a").build());
            workflowStub.completeWorkflowTask(CompleteWorkflowTaskRequest.newBuilder()
                    .setTaskToken(task.getTaskToken())
                    .addCommands(scheduleActivity(1)).addCommands(scheduleActivity(2)).build());

            for (CompletableFuture<PollActivityTaskResponse> p : waiting) {
                assertThat(p.get(3, TimeUnit.SECONDS).getTaskToken())
                        .as("both activities handed to the polls waiting on node B within 3 s").isNotEmpty();
            }
        } finally {
            toA.shutdownNow();
            toB.shutdownNow();
        }
    }

    private static Command scheduleActivity(long seq) {
        return Command.newBuilder().setScheduleActivity(ScheduleActivityCommand.newBuilder()
                .setActivitySeq(seq).setActivityType("step")
                .setInput(Payload.newBuilder().setEncoding("json/plain")
                        .setData(ByteString.copyFrom("{}", StandardCharsets.UTF_8)))
                .setOptions(ChaosSettings.activity(Duration.ofSeconds(30)))).build();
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
