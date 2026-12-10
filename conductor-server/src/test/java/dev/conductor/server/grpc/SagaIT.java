package dev.conductor.server.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.conductor.core.WorkflowStatus;
import dev.conductor.core.check.HistoryInvariants;
import dev.conductor.core.history.ActivityTaskCompleted;
import dev.conductor.core.history.ActivityTaskScheduled;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.proto.v1.ActivityOptions;
import dev.conductor.server.ReplayCheck;
import dev.conductor.server.workflow.StartWorkflowRequest;
import dev.conductor.server.workflow.WorkflowExecution;
import dev.conductor.testkit.ActivityFailedException;
import dev.conductor.testkit.NonRetryableException;
import dev.conductor.testkit.Saga;
import dev.conductor.testkit.TestWorker;
import dev.conductor.testkit.WorkflowFunction;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Sagas (SPEC §6.6): an SDK pattern, not an engine feature. Compensations are ordinary activities, so
 * they get the same durable retries as any other step, and a crash mid-compensation resumes where it was.
 */
class SagaIT extends WorkerProtocolSupport {

    private static final ActivityOptions RETRYING = ActivityOptions.newBuilder()
            .setStartToCloseTimeout(millis(5_000)).setRetryPolicy(retry(100, 3)).build();

    /** reserve → charge → ship; each successful step registers its undo before the next step runs. */
    static final WorkflowFunction ORDER = (ctx, input) -> {
        Saga saga = new Saga(ctx);
        try {
            String reservation = ctx.executeActivity("reserve", input, RETRYING);
            saga.addCompensation("release", reservation, RETRYING);
            String payment = ctx.executeActivity("charge", input, RETRYING);
            saga.addCompensation("refund", payment, RETRYING);
            return ctx.executeActivity("ship", input, RETRYING);
        } catch (ActivityFailedException e) {
            saga.compensate();
            throw e;
        }
    };

    /** What actually ran, in order, as "activity#attempt". */
    private final List<String> runs = new CopyOnWriteArrayList<>();
    private TestWorker worker;

    @AfterEach
    void stopWorker() {
        worker.close();
    }

    /** ship always fails for good; each compensation in {@code flaky} fails its first attempt. */
    private void startWorker(Set<String> flaky, Set<String> broken) {
        worker = new TestWorker("localhost", grpcServer.port(), queue).registerWorkflow("Order", ORDER);
        for (String type : List.of("reserve", "charge", "ship", "release", "refund")) {
            worker.registerActivity(type, (ctx, input) -> {
                runs.add(type + "#" + ctx.attempt());
                if (type.equals("ship")) {
                    throw new NonRetryableException("OutOfStock", "warehouse is empty");
                }
                if (broken.contains(type)) {
                    throw new NonRetryableException("RefundRejected", "card was closed");
                }
                if (flaky.contains(type) && ctx.attempt() == 1) {
                    throw new IllegalStateException(type + " is flaky");
                }
                return "\"" + type + "-ok\"";
            });
        }
        worker.start();
    }

    private WorkflowExecution runOrder() {
        String id = "wf-" + UUID.randomUUID();
        workflows.start(new StartWorkflowRequest(id, "Order", queue, null));
        await().atMost(Duration.ofSeconds(20)).until(() -> workflows.get(id).status() == WorkflowStatus.FAILED);
        assertThat(HistoryInvariants.violations(history(id))).isEmpty();
        assertThat(ReplayCheck.mismatches(ORDER, id, history(id))).isEmpty();
        return workflows.get(id);
    }

    private List<String> scheduledActivities(String workflowId) {
        return history(workflowId).stream().map(RecordedEvent::event)
                .filter(ActivityTaskScheduled.class::isInstance)
                .map(e -> ((ActivityTaskScheduled) e).activityType()).toList();
    }

    @Test
    void failedStepRunsCompensationsInReverseOrderEachRetriedUntilItSucceeds() {
        startWorker(Set.of("release", "refund"), Set.of());

        WorkflowExecution order = runOrder();

        assertThat(runs).containsExactly(
                "reserve#1", "charge#1", "ship#1",
                "refund#1", "refund#2",          // undo charge first...
                "release#1", "release#2");       // ...then undo reserve
        assertThat(scheduledActivities(order.workflowId()))
                .containsExactly("reserve", "charge", "ship", "refund", "release");
        assertThat(history(order.workflowId())).map(RecordedEvent::event)
                .filteredOn(ActivityTaskCompleted.class::isInstance)
                .extracting(e -> ((ActivityTaskCompleted) e).attempt())
                .as("reserve, charge, then two compensations that each succeeded on attempt 2")
                .containsExactly(1, 1, 2, 2);
        // The workflow still fails with the original error: compensating is cleanup, not recovery.
        assertThat(order.failure().type()).isEqualTo("ActivityFailedException");
        assertThat(order.failure().message()).contains("OutOfStock");
    }

    @Test
    void compensationThatFailsForGoodDoesNotStopTheOthers() {
        startWorker(Set.of(), Set.of("refund"));

        WorkflowExecution order = runOrder();

        assertThat(runs).containsExactly("reserve#1", "charge#1", "ship#1", "refund#1", "release#1");
        assertThat(order.failure().type()).isEqualTo("CompensationFailedException");
        assertThat(order.failure().message()).contains("refund").contains("RefundRejected");
    }
}
