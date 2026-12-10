package dev.conductor.server.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.conductor.core.WorkflowStatus;
import dev.conductor.core.check.HistoryInvariants;
import dev.conductor.core.history.ActivityTaskCompleted;
import dev.conductor.core.history.ActivityTaskScheduled;
import dev.conductor.core.history.HistoryEvent;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.proto.v1.ActivityOptions;
import dev.conductor.server.workflow.StartWorkflowRequest;
import dev.conductor.testkit.FaultInjector;
import dev.conductor.testkit.FaultPoint;
import dev.conductor.testkit.FaultSite;
import dev.conductor.testkit.TestWorker;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Kills a worker at each dangerous point of the protocol. A second, healthy worker is always running,
 * and the workflow must still complete with no completed step redone (except where at-least-once
 * activity semantics say it must be, which the idempotency key then absorbs).
 */
class WorkerCrashRecoveryIT extends WorkerProtocolSupport {

    /** Short lease so a dead worker's activity is retried within about a second. */
    private static final ActivityOptions FAST = ActivityOptions.newBuilder()
            .setStartToCloseTimeout(millis(1_000)).setRetryPolicy(retry(100, 5)).build();

    private final Map<String, AtomicInteger> runs = new ConcurrentHashMap<>();
    /** A downstream system that deduplicates on the idempotency key, e.g. a payment provider. */
    private final Map<String, String> ledger = new ConcurrentHashMap<>();
    private TestWorker first;
    private TestWorker second;

    @AfterEach
    void stopWorkers() {
        first.close();
        second.close();
    }

    /** Starts two identical workers sharing one injector; whichever hits the fault first crashes. */
    private void startWorkers(FaultInjector faults) {
        first = worker(faults).start();
        second = worker(faults).start();
    }

    private TestWorker worker(FaultInjector faults) {
        return new TestWorker("localhost", grpcServer.port(), queue)
                .withFaultInjector(faults)
                .registerWorkflow("Pipeline", (ctx, input) -> {
                    String extracted = ctx.executeActivity("extract", input, FAST);
                    String receipt = ctx.executeActivity("charge", extracted, FAST);
                    return ctx.executeActivity("notify", receipt, FAST);
                })
                .registerActivity("extract", (ctx, input) -> {
                    runs.computeIfAbsent("extract", k -> new AtomicInteger()).incrementAndGet();
                    return "\"order-42\"";
                })
                .registerActivity("charge", (ctx, input) -> {
                    runs.computeIfAbsent("charge", k -> new AtomicInteger()).incrementAndGet();
                    ledger.putIfAbsent(ctx.idempotencyKey(), "charge-from-attempt-" + ctx.attempt());
                    return "\"" + ledger.get(ctx.idempotencyKey()) + "\"";
                })
                .registerActivity("notify", (ctx, input) -> {
                    runs.computeIfAbsent("notify", k -> new AtomicInteger()).incrementAndGet();
                    return "{\"notified\":" + input + "}";
                });
    }

    /** Crashes the first time {@code when} matches, never again. */
    private static FaultInjector crashOnce(Predicate<FaultSite> when) {
        AtomicBoolean fired = new AtomicBoolean();
        return site -> when.test(site) && fired.compareAndSet(false, true);
    }

    private String runPipeline() {
        String id = "wf-" + UUID.randomUUID();
        workflows.start(new StartWorkflowRequest(id, "Pipeline", queue, null));
        await().atMost(Duration.ofSeconds(20)).until(() -> workflows.get(id).status() == WorkflowStatus.COMPLETED);
        assertThat(HistoryInvariants.violations(history(id))).isEmpty();
        assertThat(first.crashed() || second.crashed()).as("a worker actually crashed").isTrue();
        assertThat(first.crashed() && second.crashed()).as("only one did").isFalse();
        return id;
    }

    private int runs(String activityType) {
        return runs.getOrDefault(activityType, new AtomicInteger()).get();
    }

    private ActivityTaskCompleted completionOf(String workflowId, String activityType) {
        List<HistoryEvent> events = history(workflowId).stream().map(RecordedEvent::event).toList();
        long scheduledSeq = history(workflowId).stream()
                .filter(e -> e.event() instanceof ActivityTaskScheduled s && s.activityType().equals(activityType))
                .findFirst().orElseThrow().seq();
        List<ActivityTaskCompleted> completions = events.stream()
                .filter(e -> e instanceof ActivityTaskCompleted c && c.scheduledSeq() == scheduledSeq)
                .map(ActivityTaskCompleted.class::cast).toList();
        assertThat(completions).as("exactly one completion of " + activityType).hasSize(1);
        return completions.getFirst();
    }

    @Test
    void workerKilledBeforeRunningAnActivityLosesNoWork() {
        startWorkers(crashOnce(s -> s.point() == FaultPoint.ACTIVITY_RECEIVED && "charge".equals(s.activityType())));

        String id = runPipeline();

        assertThat(completionOf(id, "charge").attempt()).as("lease expired, attempt 2 ran").isEqualTo(2);
        assertThat(runs("extract")).isEqualTo(1);
        assertThat(runs("charge")).as("the crash happened before the side effect").isEqualTo(1);
        assertThat(runs("notify")).isEqualTo(1);
    }

    @Test
    void workerKilledMidWorkflowTaskIsRecoveredByReplayWithoutRedoingActivities() {
        AtomicInteger workflowTasks = new AtomicInteger();
        // Crash on the 2nd workflow task: history already holds extract's result at that point.
        startWorkers(s -> s.point() == FaultPoint.WORKFLOW_TASK_RECEIVED && workflowTasks.incrementAndGet() == 2);

        String id = runPipeline();

        assertThat(eventTypes(id)).contains("WorkflowTaskTimedOut");
        assertThat(runs("extract")).as("replayed from history, not re-run").isEqualTo(1);
        assertThat(runs("charge")).isEqualTo(1);
        assertThat(runs("notify")).isEqualTo(1);
    }

    @Test
    void crashAfterTheSideEffectRunsTheActivityAgainAndTheIdempotencyKeyAbsorbsIt() {
        startWorkers(crashOnce(s -> s.point() == FaultPoint.ACTIVITY_EXECUTED && "charge".equals(s.activityType())));

        String id = runPipeline();

        assertThat(runs("charge")).as("at-least-once: the side effect ran twice").isEqualTo(2);
        assertThat(ledger).as("but the downstream system recorded it once, under one stable key")
                .containsOnlyKeys(id + "/2")
                .containsEntry(id + "/2", "charge-from-attempt-1");
        assertThat(completionOf(id, "charge").attempt()).isEqualTo(2);
        assertThat(workflows.get(id).result().json()).contains("charge-from-attempt-1");
    }
}
