package dev.conductor.server.observability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.conductor.core.Payload;
import dev.conductor.core.WorkflowStatus;
import dev.conductor.proto.v1.ActivityOptions;
import dev.conductor.proto.v1.PollActivityTaskRequest;
import dev.conductor.proto.v1.PollActivityTaskResponse;
import dev.conductor.proto.v1.RetryPolicy;
import dev.conductor.proto.v1.WorkerServiceGrpc;
import dev.conductor.server.PostgresTestcontainer;
import dev.conductor.server.grpc.GrpcServer;
import dev.conductor.server.workflow.StartWorkflowRequest;
import dev.conductor.server.workflow.WorkflowService;
import dev.conductor.testkit.NonRetryableException;
import dev.conductor.testkit.TestWorker;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The SPEC §8 metrics, read the way Prometheus reads them: by scraping {@code /actuator/prometheus}.
 *
 * <p>{@code @SpringBootTest} turns metrics export off unless a test opts in with
 * {@link AutoConfigureObservability}, so this class gets its own Spring context. Its tests share that
 * context's meter registry, so each test uses its own workflow types, activity types and task queue,
 * and asserts only on series carrying those labels.
 *
 * <p><b>Its own database.</b> Counters are per engine node: the node that does the work counts it, and
 * Prometheus sums the nodes. Other cached Spring contexts in this JVM are other nodes, and their lease
 * reapers would happily expire this test's leases and count them in <i>their</i> registries. A separate
 * database keeps every piece of this test's work on this node.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "conductor.poll.long-poll-timeout=3s",
        "conductor.poll.recheck-interval=1s",
        "conductor.workflow-task.timeout=1s",
        "conductor.workflow-task.retry-initial-interval=200ms",
        "conductor.reaper.interval=50ms",
        "conductor.timers.interval=50ms"})
@AutoConfigureObservability(tracing = false)
// Closed after the class: no other test can reuse this context (its own database and observability
// settings), and a cached context keeps its connection pool open until the JVM exits. Three of them held
// ~33 of Postgres's 100 connections and starved MultiNodeIT's engine JVMs on CI.
@DirtiesContext
class MetricsIT {

    @DynamicPropertySource
    static void ownDatabase(DynamicPropertyRegistry registry) {
        var container = PostgresTestcontainer.startedInstance();
        registry.add("spring.datasource.url", () -> PostgresTestcontainer.jdbcUrlForDatabase("metrics_it"));
        registry.add("spring.datasource.username", container::getUsername);
        registry.add("spring.datasource.password", container::getPassword);
    }

    @Autowired
    GrpcServer grpcServer;

    @Autowired
    WorkflowService workflows;

    @Autowired
    QueueMetricsSampler sampler;

    @Autowired
    TestRestTemplate http;

    @Autowired
    ConductorMetrics metrics;

    @Autowired
    TransactionTemplate tx;

    private final String suffix = UUID.randomUUID().toString().substring(0, 8);
    private final String queue = "metrics-" + suffix;
    private TestWorker worker;

    @AfterEach
    void stopWorker() {
        if (worker != null) {
            worker.close();
        }
    }

    @Test
    void workflowAndActivityOutcomesAreCounted() {
        AtomicInteger summarizeCalls = new AtomicInteger();
        ActivityOptions fastRetry = ActivityOptions.newBuilder().setRetryPolicy(RetryPolicy.newBuilder()
                .setInitialInterval(com.google.protobuf.Duration.newBuilder().setNanos(100_000_000))
                .setBackoffCoefficient(2.0).setMaximumAttempts(3)).build();
        String research = "Research-" + suffix;
        String doomed = "Doomed-" + suffix;
        String summarize = "summarize-" + suffix;
        String reject = "reject-" + suffix;
        worker = new TestWorker("localhost", grpcServer.port(), queue)
                .registerWorkflow(research, (ctx, input) -> ctx.executeActivity(summarize, input, fastRetry))
                .registerWorkflow(doomed, (ctx, input) -> ctx.executeActivity(reject, input))
                .registerActivity(summarize, (ctx, input) -> {
                    if (summarizeCalls.incrementAndGet() == 1) {
                        throw new IllegalStateException("LLM overloaded"); // attempt 1 fails, attempt 2 succeeds
                    }
                    return "\"ok\"";
                })
                .registerActivity(reject, (ctx, input) -> {
                    throw new NonRetryableException("invalid input");
                })
                .start();

        String ok = start(research);
        String bad = start(doomed);
        await().atMost(Duration.ofSeconds(20)).until(() ->
                workflows.get(ok).status() == WorkflowStatus.COMPLETED
                        && workflows.get(bad).status() == WorkflowStatus.FAILED);

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            String scrape = scrape();
            assertThat(value(scrape, "conductor_workflows_started_total", Map.of("workflow_type", research)))
                    .isEqualTo(1.0);
            assertThat(value(scrape, "conductor_workflows_closed_total",
                    Map.of("workflow_type", research, "outcome", "completed"))).isEqualTo(1.0);
            assertThat(value(scrape, "conductor_workflows_closed_total",
                    Map.of("workflow_type", doomed, "outcome", "failed"))).isEqualTo(1.0);

            // A retry writes no history event, so attempts are counted where each one ends.
            assertThat(value(scrape, "conductor_activity_attempts_total",
                    Map.of("activity_type", summarize, "outcome", "failed"))).isEqualTo(1.0);
            assertThat(value(scrape, "conductor_activity_attempts_total",
                    Map.of("activity_type", summarize, "outcome", "completed"))).isEqualTo(1.0);
            assertThat(value(scrape, "conductor_activity_attempts_total",
                    Map.of("activity_type", reject, "outcome", "failed"))).isEqualTo(1.0);

            // Every lease is one dispatch: summarize x2, reject x1 activity leases; 2 workflow tasks per workflow.
            assertThat(value(scrape, "conductor_tasks_schedule_to_start_seconds_count",
                    Map.of("kind", "activity", "task_queue", queue))).isEqualTo(3.0);
            assertThat(value(scrape, "conductor_tasks_schedule_to_start_seconds_count",
                    Map.of("kind", "workflow", "task_queue", queue))).isEqualTo(4.0);
            // Published as a histogram, so p99 can be aggregated across engine nodes in PromQL.
            assertThat(scrape).contains("conductor_tasks_schedule_to_start_seconds_bucket{");
            assertThat(scrape).contains("conductor_transition_seconds_bucket{");
        });
    }

    @Test
    void queueDepthAndTheAgeOfTheOldestReadyTaskAreReported() {
        for (int i = 0; i < 3; i++) {
            start("Waiting-" + suffix); // no worker polls this queue: three ready workflow tasks pile up
        }

        sampler.runOnce();
        String scrape = scrape();
        assertThat(value(scrape, "conductor_tasks_pending", Map.of("kind", "workflow", "task_queue", queue)))
                .isEqualTo(3.0);
        assertThat(value(scrape, "conductor_tasks_oldest_pending_age_seconds",
                Map.of("kind", "workflow", "task_queue", queue))).isGreaterThanOrEqualTo(0.0);
        assertThat(value(scrape, "conductor_outbox_backlog", Map.of())).isGreaterThan(0.0);

        worker = new TestWorker("localhost", grpcServer.port(), queue)
                .registerWorkflow("Waiting-" + suffix, (ctx, input) -> "\"done\"")
                .start();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            sampler.runOnce();
            assertThat(value(scrape(), "conductor_tasks_pending", Map.of("kind", "workflow", "task_queue", queue)))
                    .as("a drained queue reports no backlog").isIn(0.0, null);
        });
    }

    @Test
    void anExpiredLeaseIsCountedPerQueue() throws InterruptedException {
        String type = "Abandoned-" + suffix;
        String abandon = "abandon-" + suffix;
        ActivityOptions shortLease = ActivityOptions.newBuilder()
                .setStartToCloseTimeout(com.google.protobuf.Duration.newBuilder().setNanos(300_000_000))
                .setRetryPolicy(RetryPolicy.newBuilder().setMaximumAttempts(1)).build();
        worker = new TestWorker("localhost", grpcServer.port(), queue)
                .registerWorkflow(type, (ctx, input) -> ctx.executeActivity(abandon, input, shortLease))
                .start(1, 0); // workflow tasks only: we lease the activity ourselves and never report back
        String id = start(type);

        ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", grpcServer.port()).usePlaintext().build();
        try {
            PollActivityTaskResponse task = WorkerServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(10, TimeUnit.SECONDS)
                    .pollActivityTask(PollActivityTaskRequest.newBuilder()
                            .setTaskQueue(queue).setWorkerIdentity("silent-worker").build());
            assertThat(task.getActivityType()).isEqualTo(abandon);

            await().atMost(Duration.ofSeconds(10)).until(() -> workflows.get(id).status() == WorkflowStatus.FAILED);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                String scrape = scrape();
                assertThat(value(scrape, "conductor_leases_expired_total",
                        Map.of("kind", "activity", "task_queue", queue))).isEqualTo(1.0);
                assertThat(value(scrape, "conductor_activity_attempts_total",
                        Map.of("activity_type", abandon, "outcome", "timed_out"))).isEqualTo(1.0);
            });
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void aRolledBackTransactionCountsNothing() {
        String rolledBack = "rolled-back-" + suffix;
        String committed = "committed-" + suffix;

        tx.executeWithoutResult(status -> {
            metrics.activityAttempt(rolledBack, ConductorMetrics.AttemptOutcome.COMPLETED);
            status.setRollbackOnly(); // e.g. a transition that hit an illegal command after counting
        });
        tx.executeWithoutResult(status -> metrics.activityAttempt(committed, ConductorMetrics.AttemptOutcome.COMPLETED));

        String scrape = scrape();
        assertThat(value(scrape, "conductor_activity_attempts_total", Map.of("activity_type", committed)))
                .isEqualTo(1.0);
        assertThat(value(scrape, "conductor_activity_attempts_total", Map.of("activity_type", rolledBack)))
                .as("a rolled-back change must not be counted").isNull();
    }

    // ---------- helpers ----------

    private String start(String type) {
        String id = "wf-" + UUID.randomUUID();
        workflows.start(new StartWorkflowRequest(id, type, queue, new Payload("{}")));
        return id;
    }

    private String scrape() {
        var response = http.getForEntity("/actuator/prometheus", String.class);
        assertThat(response.getStatusCode().is2xxSuccessful()).as("prometheus endpoint: %s", response).isTrue();
        return response.getBody();
    }

    /** The sample of {@code name} whose labels include all of {@code labels}, or null if there is none. */
    static Double value(String scrape, String name, Map<String, String> labels) {
        for (String line : scrape.split("\n")) {
            if (line.startsWith("#") || !(line.startsWith(name + "{") || line.startsWith(name + " "))) {
                continue;
            }
            boolean matches = labels.entrySet().stream()
                    .allMatch(l -> line.contains(l.getKey() + "=\"" + l.getValue() + "\""));
            if (matches) {
                return Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1));
            }
        }
        return null;
    }
}
