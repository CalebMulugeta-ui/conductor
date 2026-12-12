package dev.conductor.server.observability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import dev.conductor.core.WorkflowStatus;
import dev.conductor.core.history.WorkflowExecutionStarted;
import dev.conductor.proto.v1.ActivityOptions;
import dev.conductor.proto.v1.PollActivityTaskRequest;
import dev.conductor.proto.v1.PollActivityTaskResponse;
import dev.conductor.proto.v1.RetryPolicy;
import dev.conductor.proto.v1.WorkerServiceGrpc;
import dev.conductor.server.PostgresTestcontainer;
import dev.conductor.server.grpc.GrpcServer;
import dev.conductor.server.persistence.EventStore;
import dev.conductor.server.worker.WorkerTaskService;
import dev.conductor.server.workflow.StartWorkflowRequest;
import dev.conductor.server.workflow.WorkflowService;
import dev.conductor.testkit.TestWorker;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * SPEC §8 / M7: a log line written while handling a workflow carries its {@code workflow_id}, the
 * {@code task_id} involved and the workflow's {@code traceId}, so a log search can jump to the trace.
 *
 * <p>Asserts on the logging events' MDC, which is what this code controls. Rendering the MDC as JSON
 * fields is Spring Boot's structured logging ({@code logging.structured.format.console=logstash}, set in
 * docker compose), checked on the real container logs. It can't be switched on per test: Logback is
 * configured once per JVM, by whichever Spring context starts first.
 *
 * <p>The scenario is the one an operator most needs to find in logs: a worker leases an activity and goes
 * silent, and the lease expires. Own database, so this context's reaper (not another context's) handles it.
 */
@SpringBootTest(properties = {
        "management.tracing.sampling.probability=1.0",
        "conductor.reaper.interval=50ms"})
@AutoConfigureObservability
// Closed after the class: no other test can reuse this context (its own database and observability
// settings), and a cached context keeps its connection pool open until the JVM exits. Three of them held
// ~33 of Postgres's 100 connections and starved MultiNodeIT's engine JVMs on CI.
@DirtiesContext
class LogCorrelationIT {

    @DynamicPropertySource
    static void ownDatabase(DynamicPropertyRegistry registry) {
        var container = PostgresTestcontainer.startedInstance();
        registry.add("spring.datasource.url", () -> PostgresTestcontainer.jdbcUrlForDatabase("logging_it"));
        registry.add("spring.datasource.username", container::getUsername);
        registry.add("spring.datasource.password", container::getPassword);
        registry.add("conductor.grpc.port", () -> "0");
    }

    @Autowired
    GrpcServer grpcServer;

    @Autowired
    WorkflowService workflows;

    @Autowired
    EventStore eventStore;

    private final Logger workerTaskLog = (Logger) LoggerFactory.getLogger(WorkerTaskService.class);
    private final ListAppender<ILoggingEvent> captured = new ListAppender<>();

    @BeforeEach
    void captureLogs() {
        captured.start();
        workerTaskLog.addAppender(captured);
    }

    @AfterEach
    void stopCapturing() {
        workerTaskLog.detachAppender(captured);
    }

    @Test
    void anExpiredLeaseIsLoggedWithTheWorkflowTaskAndTraceIds() throws Exception {
        String queue = "logging-" + UUID.randomUUID();
        String workflowId = "wf-" + UUID.randomUUID();
        ActivityOptions shortLease = ActivityOptions.newBuilder()
                .setStartToCloseTimeout(com.google.protobuf.Duration.newBuilder().setNanos(300_000_000))
                .setRetryPolicy(RetryPolicy.newBuilder().setMaximumAttempts(1)).build();

        try (TestWorker worker = new TestWorker("localhost", grpcServer.port(), queue)
                .registerWorkflow("Abandoned", (ctx, input) -> ctx.executeActivity("abandon", input, shortLease))
                .start(1, 0)) {
            workflows.start(new StartWorkflowRequest(workflowId, "Abandoned", queue, null));

            ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", grpcServer.port()).usePlaintext().build();
            try {
                PollActivityTaskResponse task = WorkerServiceGrpc.newBlockingStub(channel)
                        .withDeadlineAfter(10, TimeUnit.SECONDS)
                        .pollActivityTask(PollActivityTaskRequest.newBuilder()
                                .setTaskQueue(queue).setWorkerIdentity("silent-worker").build());
                assertThat(task.getActivityType()).isEqualTo("abandon"); // leased, and never reported back
                await().atMost(Duration.ofSeconds(10))
                        .until(() -> workflows.get(workflowId).status() == WorkflowStatus.FAILED);
            } finally {
                channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            }
        }

        ILoggingEvent line = captured.list.stream()
                .filter(e -> e.getFormattedMessage().startsWith("Lease expired"))
                .filter(e -> workflowId.equals(e.getMDCPropertyMap().get("workflow_id")))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no lease-expired log line for " + workflowId + " in "
                        + captured.list.stream().map(ILoggingEvent::getFormattedMessage).toList()));
        String storedTraceparent = ((WorkflowExecutionStarted) eventStore.readHistory(workflowId).getFirst().event())
                .traceContext().get("traceparent");

        Map<String, String> mdc = line.getMDCPropertyMap();
        assertThat(line.getLevel().toString()).isEqualTo("INFO");
        assertThat(mdc.get("task_id")).matches("\\d+");
        assertThat(storedTraceparent).as("the start was traced").isNotNull();
        assertThat(mdc.get("traceId")).as("the log line points at the workflow's trace")
                .isEqualTo(storedTraceparent.split("-")[1]);
    }
}
