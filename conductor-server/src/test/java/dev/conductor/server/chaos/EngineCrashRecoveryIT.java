package dev.conductor.server.chaos;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.conductor.core.check.HistoryInvariants;
import dev.conductor.core.history.ActivityTaskCompleted;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.WorkflowExecutionCompleted;
import dev.conductor.proto.v1.ActivityOptions;
import dev.conductor.server.PostgresTestcontainer;
import dev.conductor.testkit.TestWorker;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Kills the engine process (SIGKILL / TerminateProcess) while every workflow is mid-activity, restarts
 * it, and checks that nothing was lost or redone. Also measures recovery time.
 */
class EngineCrashRecoveryIT {

    private static final int WORKFLOWS = 10;
    /** Longer than the engine's downtime: the leases granted before the crash must still be valid after. */
    private static final ActivityOptions SURVIVES_RESTART = ChaosSettings.activity(Duration.ofSeconds(60));

    private final String queue = "q-" + UUID.randomUUID();
    private final EngineProcess engine = new EngineProcess(PostgresTestcontainer.startedInstance(), ChaosSettings.ENGINE);
    private final WorkflowDb db = new WorkflowDb(PostgresTestcontainer.startedInstance());
    private TestWorker worker;

    @AfterEach
    void tearDown() {
        if (worker != null) {
            worker.close();
        }
        engine.close();
    }

    @Test
    void killedEngineLosesNothingAndLeasesGrantedBeforeTheCrashAreHonoredAfterRestart() {
        engine.start();
        CountDownLatch arrived = new CountDownLatch(WORKFLOWS);
        CountDownLatch gate = new CountDownLatch(1);
        AtomicInteger gatedRuns = new AtomicInteger();
        worker = new TestWorker("localhost", engine.grpcPort(), queue)
                .registerWorkflow("ThreeSteps", (ctx, input) -> {
                    String a = ctx.executeActivity("step", input, SURVIVES_RESTART);
                    String b = ctx.executeActivity("gated", a, SURVIVES_RESTART);
                    return ctx.executeActivity("step", b, SURVIVES_RESTART);
                })
                .registerActivity("step", (ctx, input) -> "[" + input + "]")
                .registerActivity("gated", (ctx, input) -> {
                    gatedRuns.incrementAndGet();
                    arrived.countDown();
                    if (!gate.await(60, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("gate never opened");
                    }
                    return "[" + input + "]";
                })
                .start(2, WORKFLOWS + 2);
        List<String> ids = new ArrayList<>();
        EngineClient client = new EngineClient(engine);
        for (int i = 0; i < WORKFLOWS; i++) {
            String id = "wf-" + UUID.randomUUID();
            client.startWorkflow(id, "ThreeSteps", queue, String.valueOf(i));
            ids.add(id);
        }
        await().atMost(Duration.ofSeconds(30)).until(() -> arrived.getCount() == 0);

        engine.kill();
        long eventsAtCrash = db.eventCount(ids);
        gate.countDown(); // activities finish during the outage; their reports retry until the engine is back
        Duration startup = engine.start();
        long ready = System.nanoTime();
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(20))
                .until(() -> db.eventCount(ids) > eventsAtCrash);
        RecoveryLog.record("engine-kill-mid-activity", startup, Duration.ofNanos(System.nanoTime() - ready));

        await().atMost(Duration.ofSeconds(30)).until(() -> db.countWithStatus(ids, "COMPLETED") == WORKFLOWS);
        assertThat(gatedRuns.get()).as("no activity re-ran: the old leases stayed valid").isEqualTo(WORKFLOWS);
        for (int i = 0; i < WORKFLOWS; i++) {
            String id = ids.get(i);
            List<RecordedEvent> history = db.history(id);
            assertThat(HistoryInvariants.violations(history)).as(id).isEmpty();
            assertThat(history).map(RecordedEvent::event).filteredOn(WorkflowExecutionCompleted.class::isInstance)
                    .hasSize(1);
            assertThat(history).map(RecordedEvent::event).filteredOn(ActivityTaskCompleted.class::isInstance)
                    .extracting(e -> ((ActivityTaskCompleted) e).attempt()).containsOnly(1);
            assertThat(db.result(id)).as("each step wraps its input in a JSON array").isEqualTo("[[[" + i + "]]]");
        }
        assertThat(db.unfinishedTasks(ids)).isZero();
    }
}
