package dev.conductor.server.chaos;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.conductor.core.check.HistoryInvariants;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.TimerFired;
import dev.conductor.core.history.TimerStarted;
import dev.conductor.server.PostgresTestcontainer;
import dev.conductor.server.ReplayCheck;
import dev.conductor.testkit.TestWorker;
import dev.conductor.testkit.WorkflowFunction;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * A durable timer outlives the engine process (SPEC §6.7): nothing about a pending timer is in memory,
 * so a node killed with SIGKILL / TerminateProcess loses nothing, and a timer that came due while no node
 * was running fires on the first scan after one comes back. Exactly once.
 */
class TimerSurvivesEngineRestartIT {

    private static final Duration NAP = Duration.ofSeconds(1);
    private static final WorkflowFunction NAPPER = (ctx, input) -> {
        ctx.sleep(NAP);
        return ctx.executeActivity("wake", input);
    };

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
    void timerThatComesDueWhileTheEngineIsDeadFiresOnceAfterRestart() {
        engine.start();
        AtomicInteger wakes = new AtomicInteger();
        worker = new TestWorker("localhost", engine.grpcPort(), queue)
                .registerWorkflow("Napper", NAPPER)
                .registerActivity("wake", (ctx, input) -> {
                    wakes.incrementAndGet();
                    return "\"awake\"";
                })
                .start();
        String id = "wf-" + UUID.randomUUID();
        new EngineClient(engine).startWorkflow(id, "Napper", queue, "1");
        await().atMost(Duration.ofSeconds(15)).until(() -> has(db.history(id), TimerStarted.class));

        engine.kill();
        // Restarting takes ~3s, so the 1s timer is overdue by the time any node is alive to fire it.
        engine.start();

        await().atMost(Duration.ofSeconds(30)).until(() -> db.countWithStatus(List.of(id), "COMPLETED") == 1);
        List<RecordedEvent> history = db.history(id);
        assertThat(HistoryInvariants.violations(history)).isEmpty();
        assertThat(ReplayCheck.mismatches(NAPPER, id, history)).isEmpty();
        assertThat(history).map(RecordedEvent::event).filteredOn(TimerFired.class::isInstance).hasSize(1);
        assertThat(Duration.between(first(history, TimerStarted.class).recordedAt(),
                first(history, TimerFired.class).recordedAt()))
                .as("never early: fire time is TimerStarted's DB time + duration")
                .isGreaterThanOrEqualTo(NAP);
        assertThat(wakes.get()).isEqualTo(1);
        assertThat(db.result(id)).isEqualTo("\"awake\"");
        assertThat(db.unfinishedTasks(List.of(id))).isZero();
    }

    private static boolean has(List<RecordedEvent> history, Class<?> type) {
        return history.stream().anyMatch(e -> type.isInstance(e.event()));
    }

    private static RecordedEvent first(List<RecordedEvent> history, Class<?> type) {
        return history.stream().filter(e -> type.isInstance(e.event())).findFirst().orElseThrow();
    }
}
