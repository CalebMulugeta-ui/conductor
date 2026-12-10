package dev.conductor.server.chaos;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.conductor.core.check.HistoryInvariants;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.TimerFired;
import dev.conductor.core.history.WorkflowExecutionCompleted;
import dev.conductor.core.history.WorkflowTaskTimedOut;
import dev.conductor.proto.v1.ActivityOptions;
import dev.conductor.server.PostgresTestcontainer;
import dev.conductor.server.ReplayCheck;
import dev.conductor.testkit.FaultInjector;
import dev.conductor.testkit.FaultPoint;
import dev.conductor.testkit.TestWorker;
import dev.conductor.testkit.WorkflowFunction;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The M3 chaos test: hundreds of workflows while workers die at random protocol points and the engine
 * process is SIGKILLed and restarted. Every workflow must complete exactly once with a valid history,
 * fire its durable timer (M4) exactly once, and replay deterministically.
 *
 * <p>The random seed is logged; with {@code -Dchaos.seed=...} the same fault decisions repeat (thread
 * timing still varies, so a rerun is similar, not identical).
 */
class ChaosIT {

    private static final Logger log = LoggerFactory.getLogger(ChaosIT.class);

    private static final int WORKFLOWS = Integer.getInteger("chaos.workflows", 200);
    private static final int WORKERS = 4;
    private static final double CRASH_PROBABILITY = 0.03;
    private static final int ENGINE_RESTARTS = 3;
    private static final ActivityOptions ACTIVITY = ChaosSettings.activity(Duration.ofSeconds(2));
    /** Activities at seqs 1, 3, 4 and a durable timer at seq 2, which must also survive every crash. */
    private static final WorkflowFunction ORDER = (ctx, input) -> {
        String reserved = ctx.executeActivity("reserve", input, ACTIVITY);
        ctx.sleep(Duration.ofMillis(200));
        String charged = ctx.executeActivity("charge", reserved, ACTIVITY);
        return ctx.executeActivity("confirm", charged, ACTIVITY);
    };
    private static final int[] ACTIVITY_SEQS = {1, 3, 4};

    private final long seed = Long.getLong("chaos.seed", System.nanoTime());
    private final Random random = new Random(seed);
    private final String queue = "chaos-" + UUID.randomUUID();
    private final EngineProcess engine = new EngineProcess(PostgresTestcontainer.startedInstance(), ChaosSettings.ENGINE);
    private final WorkflowDb db = new WorkflowDb(PostgresTestcontainer.startedInstance());

    private final Map<FaultPoint, AtomicInteger> crashes = new EnumMap<>(FaultPoint.class);
    private final AtomicInteger activityRuns = new AtomicInteger();
    /** The downstream system: first write per idempotency key wins, later duplicates are absorbed. */
    private final Map<String, String> ledger = new ConcurrentHashMap<>();
    private final List<TestWorker> workers = new CopyOnWriteArrayList<>();
    private final ScheduledExecutorService supervisor = Executors.newSingleThreadScheduledExecutor();
    private final List<String> ids = new CopyOnWriteArrayList<>();

    @AfterEach
    void tearDown() throws InterruptedException {
        supervisor.shutdownNow();
        supervisor.awaitTermination(10, TimeUnit.SECONDS);
        workers.forEach(TestWorker::close);
        engine.close();
    }

    @Test
    void everyWorkflowCompletesExactlyOnceDespiteWorkerAndEngineCrashes() {
        log.info("chaos: {} workflows, seed {} (rerun with -Dchaos.seed={})", WORKFLOWS, seed, seed);
        for (FaultPoint point : FaultPoint.values()) {
            crashes.put(point, new AtomicInteger());
        }
        engine.start();
        for (int i = 0; i < WORKERS; i++) {
            workers.add(newWorker());
        }
        supervisor.scheduleWithFixedDelay(this::replaceCrashedWorkers, 100, 100, TimeUnit.MILLISECONDS);

        Thread starter = Thread.ofVirtual().start(this::startAllWorkflows);

        // Restart 1 lands mid-way through starting workflows; 2 and 3 while they execute.
        restartEngineWhen("chaos-restart-1-during-starts", () -> ids.size() >= WORKFLOWS / 2);
        restartEngineWhen("chaos-restart-2", () -> db.countWithStatus(ids, "COMPLETED") >= WORKFLOWS / 3);
        restartEngineWhen("chaos-restart-3", () -> db.countWithStatus(ids, "COMPLETED") >= 2L * WORKFLOWS / 3);

        await().atMost(Duration.ofSeconds(60)).until(() -> !starter.isAlive());
        assertThat(ids).hasSize(WORKFLOWS);
        await().atMost(Duration.ofMinutes(5)).pollInterval(Duration.ofMillis(500))
                .until(() -> db.countWithStatus(ids, "COMPLETED") == WORKFLOWS);
        supervisor.shutdownNow();

        log.info("chaos: done. crashes {}, activity runs {} for {} activities, engine restarts {}",
                crashes, activityRuns.get(), 3 * WORKFLOWS, ENGINE_RESTARTS);
        assertFaultsReallyHappened();
        assertEveryHistoryIsValidAndCompletedExactlyOnce();
        assertSideEffectsAreAtLeastOnceButDeduplicated();
        assertThat(db.unfinishedTasks(ids)).as("no orphaned tasks").isZero();
    }

    // ---------- chaos machinery ----------

    private TestWorker newWorker() {
        FaultInjector faults = site -> {
            boolean crash = random.nextDouble() < CRASH_PROBABILITY;
            if (crash) {
                crashes.get(site.point()).incrementAndGet();
            }
            return crash;
        };
        return new TestWorker("localhost", engine.grpcPort(), queue)
                .withFaultInjector(faults)
                .registerWorkflow("Order", ORDER)
                .registerActivity("reserve", (ctx, input) -> sideEffect(ctx.idempotencyKey(), "{\"r\":" + input + "}"))
                .registerActivity("charge", (ctx, input) -> sideEffect(ctx.idempotencyKey(), "{\"c\":" + input + "}"))
                .registerActivity("confirm", (ctx, input) -> sideEffect(ctx.idempotencyKey(), "{\"f\":" + input + "}"))
                .start(4, 8);
    }

    private String sideEffect(String idempotencyKey, String output) {
        activityRuns.incrementAndGet();
        ledger.putIfAbsent(idempotencyKey, output);
        return output;
    }

    private void replaceCrashedWorkers() {
        for (TestWorker worker : workers) {
            if (worker.crashed()) {
                workers.remove(worker);
                Thread.ofVirtual().start(worker::close); // closing waits for its threads; don't block here
                workers.add(newWorker());
            }
        }
    }

    private void startAllWorkflows() {
        EngineClient client = new EngineClient(engine);
        for (int i = 0; i < WORKFLOWS; i++) {
            String id = "chaos-" + i + "-" + UUID.randomUUID();
            client.startWorkflow(id, "Order", queue, String.valueOf(i));
            ids.add(id);
        }
    }

    private void restartEngineWhen(String scenario, java.util.concurrent.Callable<Boolean> condition) {
        await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofMillis(50)).until(condition);
        engine.kill();
        List<String> known = List.copyOf(ids);
        LongSupplier events = () -> db.eventCount(known);
        long eventsAtCrash = events.getAsLong();
        Duration startup = engine.start();
        long ready = System.nanoTime();
        await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(20))
                .until(() -> events.getAsLong() > eventsAtCrash);
        RecoveryLog.record(scenario, startup, Duration.ofNanos(System.nanoTime() - ready));
    }

    // ---------- assertions ----------

    private void assertFaultsReallyHappened() {
        // A chaos test in which nothing crashed proves nothing.
        assertThat(crashes).allSatisfy((point, count) ->
                assertThat(count.get()).as("worker crashes at " + point).isPositive());
    }

    private void assertEveryHistoryIsValidAndCompletedExactlyOnce() {
        int historiesWithTimedOutTasks = 0;
        for (int i = 0; i < WORKFLOWS; i++) {
            String id = ids.get(i);
            List<RecordedEvent> history = db.history(id);
            assertThat(HistoryInvariants.violations(history)).as("invariants of " + id).isEmpty();
            for (int n = 0; n < history.size(); n++) {
                assertThat(history.get(n).seq()).as("contiguous seqs in " + id).isEqualTo(n + 1);
            }
            assertThat(history).map(RecordedEvent::event).filteredOn(WorkflowExecutionCompleted.class::isInstance)
                    .as("completions of " + id).hasSize(1);
            assertThat(history).map(RecordedEvent::event).filteredOn(TimerFired.class::isInstance)
                    .as("timer firings of " + id).hasSize(1);
            assertThat(ReplayCheck.mismatches(ORDER, id, history)).as("replay of " + id).isEmpty();
            String input = id.split("-")[1];
            assertThat(db.result(id)).as("result of " + id)
                    .isEqualToIgnoringWhitespace("{\"f\":{\"c\":{\"r\":" + input + "}}}");
            if (history.stream().anyMatch(e -> e.event() instanceof WorkflowTaskTimedOut)) {
                historiesWithTimedOutTasks++;
            }
        }
        assertThat(historiesWithTimedOutTasks).as("crashes are visible in histories").isPositive();
    }

    private void assertSideEffectsAreAtLeastOnceButDeduplicated() {
        List<String> expectedKeys = new ArrayList<>();
        for (String id : ids) {
            for (int seq : ACTIVITY_SEQS) {
                expectedKeys.add(id + "/" + seq);
            }
        }
        assertThat(ledger.keySet()).as("each activity recorded downstream exactly once")
                .containsExactlyInAnyOrderElementsOf(expectedKeys);
        assertThat(activityRuns.get()).as("at-least-once: some activities ran more than once")
                .isGreaterThan(3 * WORKFLOWS);
    }
}
