package dev.conductor.server.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.google.protobuf.ByteString;
import dev.conductor.core.history.HistoryEvent;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.proto.v1.ActivityOptions;
import dev.conductor.proto.v1.Command;
import dev.conductor.proto.v1.CompleteWorkflowTaskRequest;
import dev.conductor.proto.v1.Payload;
import dev.conductor.proto.v1.PollActivityTaskRequest;
import dev.conductor.proto.v1.PollActivityTaskResponse;
import dev.conductor.proto.v1.PollWorkflowTaskRequest;
import dev.conductor.proto.v1.PollWorkflowTaskResponse;
import dev.conductor.proto.v1.RetryPolicy;
import dev.conductor.proto.v1.ScheduleActivityCommand;
import dev.conductor.proto.v1.WorkerServiceGrpc;
import dev.conductor.server.PostgresTestcontainer;
import dev.conductor.server.persistence.EventStore;
import dev.conductor.server.workflow.StartWorkflowRequest;
import dev.conductor.server.workflow.WorkflowService;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Shared setup for worker-protocol tests: one Spring context with short timeouts, a real gRPC channel,
 * a real HTTP port (for signals), and a fresh task queue per test so tests never see each other's tasks.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "conductor.poll.long-poll-timeout=3s",
        "conductor.poll.recheck-interval=1s",
        "conductor.workflow-task.timeout=1s",
        "conductor.workflow-task.retry-initial-interval=200ms",
        "conductor.reaper.interval=50ms",
        "conductor.timers.interval=50ms"})
@Import(PostgresTestcontainer.class)
abstract class WorkerProtocolSupport {

    @Autowired
    GrpcServer grpcServer;

    @Autowired
    WorkflowService workflows;

    @Autowired
    EventStore eventStore;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    TestRestTemplate http;

    ManagedChannel channel;
    String queue;

    @BeforeEach
    void connect() {
        channel = ManagedChannelBuilder.forAddress("localhost", grpcServer.port()).usePlaintext().build();
        queue = "q-" + UUID.randomUUID();
    }

    @AfterEach
    void disconnect() throws InterruptedException {
        channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }

    WorkerServiceGrpc.WorkerServiceBlockingStub stub() {
        return WorkerServiceGrpc.newBlockingStub(channel).withDeadlineAfter(10, TimeUnit.SECONDS);
    }

    String startWorkflow() {
        String id = "wf-" + UUID.randomUUID();
        workflows.start(new StartWorkflowRequest(id, "TestWorkflow", queue, null));
        return id;
    }

    PollWorkflowTaskResponse pollWorkflowTask() {
        PollWorkflowTaskResponse task = stub().pollWorkflowTask(
                PollWorkflowTaskRequest.newBuilder().setTaskQueue(queue).setWorkerIdentity("test-worker").build());
        assertThat(task.getTaskToken()).as("expected a workflow task").isNotEmpty();
        return task;
    }

    PollActivityTaskResponse pollActivityTask() {
        PollActivityTaskResponse task = stub().pollActivityTask(
                PollActivityTaskRequest.newBuilder().setTaskQueue(queue).setWorkerIdentity("test-worker").build());
        assertThat(task.getTaskToken()).as("expected an activity task").isNotEmpty();
        return task;
    }

    void completeWorkflowTask(ByteString token, Command... commands) {
        stub().completeWorkflowTask(CompleteWorkflowTaskRequest.newBuilder()
                .setTaskToken(token).addAllCommands(List.of(commands)).build());
    }

    static Command scheduleActivity(long seq, String type, ActivityOptions options) {
        ScheduleActivityCommand.Builder c = ScheduleActivityCommand.newBuilder()
                .setActivitySeq(seq).setActivityType(type).setInput(payload("{\"n\":" + seq + "}"));
        if (options != null) {
            c.setOptions(options);
        }
        return Command.newBuilder().setScheduleActivity(c).build();
    }

    /** Starts a workflow and completes its first workflow task by scheduling one activity. */
    String workflowWithOneActivity(ActivityOptions options) {
        String id = startWorkflow();
        completeWorkflowTask(pollWorkflowTask().getTaskToken(), scheduleActivity(1, "act", options));
        return id;
    }

    static Payload payload(String json) {
        return Payload.newBuilder().setData(ByteString.copyFrom(json, StandardCharsets.UTF_8))
                .setEncoding("json/plain").build();
    }

    static String text(Payload payload) {
        return payload.getData().toString(StandardCharsets.UTF_8);
    }

    static com.google.protobuf.Duration millis(long ms) {
        return ProtoMapper.toProto(Duration.ofMillis(ms));
    }

    static RetryPolicy retry(long initialMs, int maxAttempts, String... nonRetryableTypes) {
        return RetryPolicy.newBuilder().setInitialInterval(millis(initialMs)).setBackoffCoefficient(2.0)
                .setMaximumInterval(millis(10_000)).setMaximumAttempts(maxAttempts)
                .addAllNonRetryableErrorTypes(List.of(nonRetryableTypes)).build();
    }

    List<RecordedEvent> history(String workflowId) {
        return eventStore.readHistory(workflowId);
    }

    List<String> eventTypes(String workflowId) {
        return history(workflowId).stream().map(e -> e.event().eventType()).toList();
    }

    <E extends HistoryEvent> E awaitEvent(String workflowId, Class<E> type) {
        await().atMost(Duration.ofSeconds(10)).until(() -> lastEvent(workflowId, type) != null);
        return lastEvent(workflowId, type);
    }

    <E extends HistoryEvent> E lastEvent(String workflowId, Class<E> type) {
        return history(workflowId).stream().map(RecordedEvent::event)
                .filter(type::isInstance).map(type::cast).reduce((a, b) -> b).orElse(null);
    }

    long pendingWorkflowTasks(String workflowId) {
        return jdbc.sql("SELECT count(*) FROM tasks WHERE workflow_id = ? AND kind = 'WORKFLOW' AND status = 'PENDING'")
                .param(workflowId).query(Long.class).single();
    }
}
