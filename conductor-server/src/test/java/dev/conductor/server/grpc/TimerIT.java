package dev.conductor.server.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.google.protobuf.ByteString;
import dev.conductor.core.check.HistoryInvariants;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.TimerFired;
import dev.conductor.core.history.TimerStarted;
import dev.conductor.core.history.WorkflowTaskScheduled;
import dev.conductor.proto.v1.CancelTimerCommand;
import dev.conductor.proto.v1.Command;
import dev.conductor.proto.v1.CompleteActivityTaskRequest;
import dev.conductor.proto.v1.CompleteWorkflowCommand;
import dev.conductor.proto.v1.StartTimerCommand;
import dev.conductor.server.persistence.TimerRepository.DueTimer;
import dev.conductor.server.timer.TimerFirer;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/** Durable timers through the raw worker protocol (SPEC §6.7). */
class TimerIT extends WorkerProtocolSupport {

    @Autowired
    TimerFirer timerFirer;

    static Command startTimer(long seq, long ms) {
        return Command.newBuilder().setStartTimer(
                StartTimerCommand.newBuilder().setTimerSeq(seq).setDuration(millis(ms))).build();
    }

    static Command cancelTimer(long seq) {
        return Command.newBuilder().setCancelTimer(CancelTimerCommand.newBuilder().setTimerSeq(seq)).build();
    }

    static Command completeWorkflow() {
        return Command.newBuilder().setCompleteWorkflow(CompleteWorkflowCommand.getDefaultInstance()).build();
    }

    String timerStatus(String workflowId, long timerSeq) {
        return jdbc.sql("SELECT status FROM timers WHERE workflow_id = ? AND timer_seq = ?")
                .param(workflowId).param(timerSeq).query(String.class).single();
    }

    RecordedEvent recorded(String workflowId, Class<?> type) {
        return history(workflowId).stream().filter(e -> type.isInstance(e.event())).findFirst().orElseThrow();
    }

    long count(String workflowId, Class<?> type) {
        return history(workflowId).stream().filter(e -> type.isInstance(e.event())).count();
    }

    @Test
    void timerFiresNoEarlierThanItsDurationAndWakesTheWorkflow() {
        String id = startWorkflow();
        completeWorkflowTask(pollWorkflowTask().getTaskToken(), startTimer(1, 500));
        assertThat(timerStatus(id, 1)).isEqualTo("PENDING");

        awaitEvent(id, TimerFired.class);

        // Both timestamps are database time, so this holds even with several engine nodes.
        Duration waited = Duration.between(recorded(id, TimerStarted.class).recordedAt(),
                recorded(id, TimerFired.class).recordedAt());
        assertThat(waited).isGreaterThanOrEqualTo(Duration.ofMillis(500));
        assertThat(timerStatus(id, 1)).isEqualTo("FIRED");
        assertThat(eventTypes(id)).endsWith("TimerStarted", "TimerFired", "WorkflowTaskScheduled");

        // The woken workflow task sees the TimerFired event and can finish.
        completeWorkflowTask(pollWorkflowTask().getTaskToken(), completeWorkflow());
        assertThat(HistoryInvariants.violations(history(id))).isEmpty();
    }

    @Test
    void canceledTimerNeverFires() {
        String id = startWorkflow();
        completeWorkflowTask(pollWorkflowTask().getTaskToken(),
                startTimer(1, 1_000), scheduleActivity(2, "act", null));
        // The activity finishing wakes the workflow, which then cancels the timer before it is due.
        stub().completeActivityTask(CompleteActivityTaskRequest.newBuilder()
                .setTaskToken(pollActivityTask().getTaskToken()).setResult(payload("1")).build());
        completeWorkflowTask(pollWorkflowTask().getTaskToken(), cancelTimer(1));
        assertThat(timerStatus(id, 1)).isEqualTo("CANCELED");

        await().during(Duration.ofMillis(1_500)).atMost(Duration.ofSeconds(3))
                .until(() -> count(id, TimerFired.class) == 0);
        assertThat(pendingWorkflowTasks(id)).isZero();
    }

    @Test
    void dueTimerFiresExactlyOnceWhenManyFirersRaceForIt() throws Exception {
        String id = startWorkflow();
        completeWorkflowTask(pollWorkflowTask().getTaskToken(), startTimer(1, 300));
        await().until(() -> jdbc.sql("SELECT fire_at <= now() FROM timers WHERE workflow_id = ?")
                .param(id).query(Boolean.class).single());

        // Eight engine nodes all found the timer in their scan and try to fire it at once. They call fire()
        // directly, not runOnce(): the background firer may already have fired it, and every one of these
        // calls must then be a no-op rather than skipped because the scan no longer returns the row.
        int firers = 8;
        CountDownLatch go = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> runs = new ArrayList<>();
            for (int i = 0; i < firers; i++) {
                runs.add(pool.submit(() -> {
                    go.await();
                    timerFirer.fire(new DueTimer(id, 1));
                    return null;
                }));
            }
            go.countDown();
            for (Future<?> run : runs) {
                run.get();
            }
        }

        awaitEvent(id, TimerFired.class);
        assertThat(count(id, TimerFired.class)).isEqualTo(1);
        assertThat(count(id, WorkflowTaskScheduled.class)).as("initial task + one wake-up").isEqualTo(2);
        assertThat(HistoryInvariants.violations(history(id))).isEmpty();
    }

    @Test
    void closingTheWorkflowCancelsItsPendingTimers() {
        String id = startWorkflow();
        completeWorkflowTask(pollWorkflowTask().getTaskToken(), startTimer(1, 3_600_000), completeWorkflow());

        assertThat(timerStatus(id, 1)).as("no scanner should ever look at it again").isEqualTo("CANCELED");
    }

    @Test
    void invalidTimerCommandsAreRejected() {
        startWorkflow();
        ByteString token = pollWorkflowTask().getTaskToken();

        assertThatThrownBy(() -> completeWorkflowTask(token, startTimer(1, 0)))
                .isInstanceOf(StatusRuntimeException.class)
                .extracting(e -> ((StatusRuntimeException) e).getStatus().getCode())
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThatThrownBy(() -> completeWorkflowTask(token, cancelTimer(7)))
                .isInstanceOf(StatusRuntimeException.class)
                .hasMessageContaining("never started")
                .extracting(e -> ((StatusRuntimeException) e).getStatus().getCode())
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }
}
