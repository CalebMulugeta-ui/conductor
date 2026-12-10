package dev.conductor.core.decide;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.conductor.core.Payload;
import dev.conductor.core.command.CancelTimer;
import dev.conductor.core.command.CompleteWorkflow;
import dev.conductor.core.command.StartTimer;
import dev.conductor.core.history.HistoryEvent;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.SignalReceived;
import dev.conductor.core.history.TimerCanceled;
import dev.conductor.core.history.TimerFired;
import dev.conductor.core.history.TimerStarted;
import dev.conductor.core.history.WorkflowExecutionCompleted;
import dev.conductor.core.history.WorkflowExecutionStarted;
import dev.conductor.core.history.WorkflowTaskCompleted;
import dev.conductor.core.history.WorkflowTaskScheduled;
import dev.conductor.core.history.WorkflowTaskStarted;
import dev.conductor.core.state.WorkflowState;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class TimerAndSignalDecisionsTest {

    private static final Duration MINUTE = Duration.ofMinutes(1);
    private static final Payload YES = new Payload("true");

    private static WorkflowState stateOf(HistoryEvent... events) {
        WorkflowState state = WorkflowState.empty();
        applyAll(state, List.of(events));
        return state;
    }

    /** Applying decided events to state proves the reducer accepts them. */
    private static void applyAll(WorkflowState state, List<HistoryEvent> events) {
        for (HistoryEvent e : events) {
            state.apply(new RecordedEvent(state.lastSeq() + 1, Instant.EPOCH, e));
        }
    }

    /** Seqs 1-3: a started workflow task. */
    private static WorkflowState inFlight() {
        return stateOf(new WorkflowExecutionStarted("W", "q", null),
                new WorkflowTaskScheduled(), new WorkflowTaskStarted(2, "w"));
    }

    /** Seqs 1-5: timer 1 started at seq 5, no workflow task open. */
    private static WorkflowState waitingOnTimer() {
        return stateOf(new WorkflowExecutionStarted("W", "q", null),
                new WorkflowTaskScheduled(), new WorkflowTaskStarted(2, "w"),
                new WorkflowTaskCompleted(2, 3), new TimerStarted(1, MINUTE));
    }

    /** waitingOnTimer, then a new workflow task in flight (seqs 6-7). */
    private static WorkflowState inFlightWithOpenTimer() {
        WorkflowState state = waitingOnTimer();
        applyAll(state, List.of(new WorkflowTaskScheduled(), new WorkflowTaskStarted(6, "w")));
        return state;
    }

    // ---------- StartTimer / CancelTimer commands ----------

    @Test
    void startTimerCommandRecordsTimerStarted() {
        WorkflowState state = inFlight();

        List<HistoryEvent> events = WorkflowDecisions.completeWorkflowTask(state, List.of(new StartTimer(1, MINUTE)));

        assertThat(events).containsExactly(new WorkflowTaskCompleted(2, 3), new TimerStarted(1, MINUTE));
        applyAll(state, events);
        assertThat(state.openTimers()).containsOnlyKeys(1L);
    }

    @Test
    void cancelTimerCommandRecordsTimerCanceled() {
        WorkflowState state = inFlightWithOpenTimer();

        List<HistoryEvent> events = WorkflowDecisions.completeWorkflowTask(state, List.of(new CancelTimer(1)));

        assertThat(events).containsExactly(new WorkflowTaskCompleted(6, 7), new TimerCanceled(1));
        applyAll(state, events);
        assertThat(state.openTimers()).isEmpty();
    }

    @Test
    void timerStartedAndCanceledInTheSameBatchIsAccepted() {
        WorkflowState state = inFlight();

        List<HistoryEvent> events = WorkflowDecisions.completeWorkflowTask(state,
                List.of(new StartTimer(1, MINUTE), new CancelTimer(1)));

        assertThat(events).containsExactly(new WorkflowTaskCompleted(2, 3),
                new TimerStarted(1, MINUTE), new TimerCanceled(1));
        applyAll(state, events);
    }

    @Test
    void cancelingATimerThatFiredWhileTheTaskWasInFlightIsANoOp() {
        // The race: the worker decided to cancel (a signal won), but the timer fired before its completion
        // arrived. Rejecting the completion would fail a correct worker; the SDK's replay sees TimerFired
        // in history and never re-sends the cancel, so dropping it is deterministic.
        WorkflowState state = inFlightWithOpenTimer();
        applyAll(state, WorkflowDecisions.fireTimer(state, 1));

        List<HistoryEvent> events = WorkflowDecisions.completeWorkflowTask(state,
                List.of(new CancelTimer(1), new CompleteWorkflow(YES)));

        assertThat(events).containsExactly(new WorkflowTaskCompleted(6, 7), new WorkflowExecutionCompleted(YES));
        applyAll(state, events);
    }

    @Test
    void cancelingATimerThatNeverStartedIsRejected() {
        assertThatThrownBy(() -> WorkflowDecisions.completeWorkflowTask(inFlight(), List.of(new CancelTimer(9))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("timer 9 was never started");
    }

    @Test
    void timerCommandsValidateTheirFields() {
        assertThatThrownBy(() -> new StartTimer(0, MINUTE)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new StartTimer(1, Duration.ofMillis(-1))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new CancelTimer(0)).isInstanceOf(IllegalArgumentException.class);
    }

    // ---------- firing ----------

    @Test
    void firingADueTimerRecordsTimerFiredAndSchedulesAWorkflowTask() {
        WorkflowState state = waitingOnTimer();

        List<HistoryEvent> events = WorkflowDecisions.fireTimer(state, 1);

        assertThat(events).containsExactly(new TimerFired(1), new WorkflowTaskScheduled());
        applyAll(state, events);
    }

    @Test
    void firingWhileAWorkflowTaskIsInFlightDefersToTheFollowUpRule() {
        WorkflowState state = inFlightWithOpenTimer();

        List<HistoryEvent> events = WorkflowDecisions.fireTimer(state, 1);

        assertThat(events).containsExactly(new TimerFired(1));
        applyAll(state, events);
        assertThat(WorkflowDecisions.completeWorkflowTask(state, List.of()))
                .containsExactly(new WorkflowTaskCompleted(6, 7), new WorkflowTaskScheduled());
    }

    @Test
    void firingATimerThatIsNoLongerOpenDoesNothing() {
        // Two scanners (or engine nodes) can pick the same due timer; the second must be a no-op.
        WorkflowState state = waitingOnTimer();
        applyAll(state, WorkflowDecisions.fireTimer(state, 1));

        assertThat(WorkflowDecisions.fireTimer(state, 1)).isEmpty();
        assertThat(WorkflowDecisions.fireTimer(state, 42)).isEmpty();
    }

    @Test
    void timersOfAClosedWorkflowDoNotFire() {
        WorkflowState state = stateOf(new WorkflowExecutionStarted("W", "q", null),
                new WorkflowTaskScheduled(), new WorkflowTaskStarted(2, "w"),
                new WorkflowTaskCompleted(2, 3), new TimerStarted(1, MINUTE), new WorkflowExecutionCompleted(null));

        assertThat(WorkflowDecisions.fireTimer(state, 1)).isEmpty();
    }

    // ---------- signals ----------

    @Test
    void signalSchedulesAWorkflowTaskWhenNoneIsOpen() {
        WorkflowState state = waitingOnTimer();

        List<HistoryEvent> events = WorkflowDecisions.signal(state, "approve", YES, null);

        assertThat(events).containsExactly(new SignalReceived("approve", YES, null), new WorkflowTaskScheduled());
        applyAll(state, events);
    }

    @Test
    void signalWhileAWorkflowTaskIsOpenOnlyRecordsTheSignal() {
        WorkflowState state = inFlight();

        assertThat(WorkflowDecisions.signal(state, "approve", YES, null))
                .containsExactly(new SignalReceived("approve", YES, null));
    }

    @Test
    void retriedSignalWithTheSameRequestIdIsRecordedOnce() {
        WorkflowState state = waitingOnTimer();
        applyAll(state, WorkflowDecisions.signal(state, "approve", YES, "req-1"));

        assertThat(WorkflowDecisions.signal(state, "approve", YES, "req-1")).isEmpty();
        assertThat(WorkflowDecisions.signal(state, "approve", YES, "req-2")).hasSize(1);
    }

    @Test
    void retryOfASignalThatWasDeliveredBeforeTheWorkflowClosedIsStillADuplicateNotAnError() {
        // The first request was recorded and the workflow then finished; the client, which never saw the
        // response, retries. Answering 409 would report a failure for a signal that was delivered.
        WorkflowState state = stateOf(new WorkflowExecutionStarted("W", "q", null),
                new SignalReceived("approve", YES, "req-1"),
                new WorkflowTaskScheduled(), new WorkflowTaskStarted(3, "w"),
                new WorkflowTaskCompleted(3, 4), new WorkflowExecutionCompleted(null));

        assertThat(WorkflowDecisions.signal(state, "approve", YES, "req-1")).isEmpty();
        assertThatThrownBy(() -> WorkflowDecisions.signal(state, "approve", YES, "req-2"))
                .isInstanceOf(WorkflowClosedException.class);
    }

    @Test
    void signalToAClosedWorkflowIsRejected() {
        WorkflowState state = stateOf(new WorkflowExecutionStarted("W", "q", null),
                new WorkflowTaskScheduled(), new WorkflowTaskStarted(2, "w"),
                new WorkflowTaskCompleted(2, 3), new WorkflowExecutionCompleted(null));

        assertThatThrownBy(() -> WorkflowDecisions.signal(state, "approve", YES, null))
                .isInstanceOf(WorkflowClosedException.class)
                .hasMessageContaining("COMPLETED");
    }
}
