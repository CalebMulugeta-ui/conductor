package dev.conductor.core.state;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.conductor.core.Payload;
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
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Reducer rules for durable timers (SPEC §6.7) and signals (SPEC §6.8). */
class TimerAndSignalStateTest {

    private static final Payload YES = new Payload("{\"approved\":true}");
    private static final Duration HOUR = Duration.ofHours(1);

    private static List<RecordedEvent> history(HistoryEvent... events) {
        List<RecordedEvent> recorded = new ArrayList<>();
        for (int i = 0; i < events.length; i++) {
            recorded.add(new RecordedEvent(i + 1, Instant.EPOCH, events[i]));
        }
        return recorded;
    }

    /** Seqs 1-4: started, then a completed workflow task, so a command batch is open at seq 5. */
    private static HistoryEvent[] prefix(HistoryEvent... rest) {
        List<HistoryEvent> events = new ArrayList<>(List.of(
                new WorkflowExecutionStarted("Approval", "q", null),
                new WorkflowTaskScheduled(),
                new WorkflowTaskStarted(2, "w"),
                new WorkflowTaskCompleted(2, 3)));
        events.addAll(List.of(rest));
        return events.toArray(HistoryEvent[]::new);
    }

    @Test
    void startedTimerIsOpenUntilItFires() {
        WorkflowState state = WorkflowState.replay(history(prefix(new TimerStarted(1, HOUR))));

        assertThat(state.openTimers()).containsOnlyKeys(1L);
        assertThat(state.openTimers().get(1L)).isEqualTo(new OpenTimer(1, 5, HOUR));

        state.apply(new RecordedEvent(6, Instant.EPOCH, new TimerFired(1)));
        assertThat(state.openTimers()).isEmpty();
    }

    @Test
    void canceledTimerIsNoLongerOpen() {
        WorkflowState state = WorkflowState.replay(history(prefix(
                new TimerStarted(1, HOUR),          // 5
                new WorkflowTaskScheduled(),        // 6
                new WorkflowTaskStarted(6, "w"),    // 7
                new WorkflowTaskCompleted(6, 7),    // 8
                new TimerCanceled(1))));            // 9

        assertThat(state.openTimers()).isEmpty();
    }

    @Test
    void timerCanBeStartedAndCanceledInOneCommandBatch() {
        WorkflowState state = WorkflowState.replay(history(prefix(new TimerStarted(1, HOUR), new TimerCanceled(1))));

        assertThat(state.openTimers()).isEmpty();
    }

    @Test
    void timerCannotFireTwice() {
        // "Fires once" is enforced here, not by the timer scanner: a second firer's event is illegal.
        assertIllegal(history(prefix(new TimerStarted(1, HOUR), new TimerFired(1), new TimerFired(1))),
                "no open timer 1");
    }

    @Test
    void canceledTimerCannotFire() {
        assertIllegal(history(prefix(new TimerStarted(1, HOUR), new TimerCanceled(1), new TimerFired(1))),
                "no open timer 1");
    }

    @Test
    void firedTimerCannotBeCanceled() {
        assertIllegal(history(prefix(
                new TimerStarted(1, HOUR),          // 5
                new TimerFired(1),                  // 6
                new WorkflowTaskScheduled(),        // 7
                new WorkflowTaskStarted(7, "w"),    // 8
                new WorkflowTaskCompleted(7, 8),    // 9
                new TimerCanceled(1))), "no open timer 1");
    }

    @Test
    void unknownTimerCannotFire() {
        assertIllegal(history(prefix(new TimerFired(7))), "no open timer 7");
    }

    @Test
    void timerSeqCannotBeReused() {
        assertIllegal(history(prefix(new TimerStarted(1, HOUR), new TimerFired(1),
                new WorkflowTaskScheduled(), new WorkflowTaskStarted(7, "w"), new WorkflowTaskCompleted(7, 8),
                new TimerStarted(1, HOUR))), "timerSeq 1");
    }

    @Test
    void timerCommandsMustBeInACommandBatch() {
        assertIllegal(history(new WorkflowExecutionStarted("W", "q", null), new TimerStarted(1, HOUR)), "command");
    }

    @Test
    void timerFiredIsNotACommandAndMayArriveAnytimeWhileRunning() {
        WorkflowState state = WorkflowState.replay(history(prefix(
                new TimerStarted(1, HOUR), new WorkflowTaskScheduled(), new TimerFired(1))));

        assertThat(state.openTimers()).isEmpty();
    }

    @Test
    void signalsAreRecordedWhileRunning() {
        WorkflowState state = WorkflowState.replay(history(
                new WorkflowExecutionStarted("W", "q", null),
                new SignalReceived("approve", YES, null),     // before any workflow task: buffered in history
                new WorkflowTaskScheduled(),
                new SignalReceived("approve", null, null)));

        assertThat(state.lastSeq()).isEqualTo(4);
    }

    @Test
    void signalToAClosedWorkflowIsIllegal() {
        assertIllegal(history(prefix(new WorkflowExecutionCompleted(null), new SignalReceived("approve", YES, null))),
                "closed");
    }

    @Test
    void signalRequestIdCannotBeRecordedTwice() {
        WorkflowState state = WorkflowState.replay(history(
                new WorkflowExecutionStarted("W", "q", null), new SignalReceived("approve", YES, "req-1")));
        assertThat(state.hasSignalRequestId("req-1")).isTrue();
        assertThat(state.hasSignalRequestId("req-2")).isFalse();

        assertIllegal(history(new WorkflowExecutionStarted("W", "q", null),
                new SignalReceived("approve", YES, "req-1"),
                new SignalReceived("approve", YES, "req-1")), "req-1");
    }

    @Test
    void signalOrTimerWhileAWorkflowTaskIsInFlightNeedsAFollowUpTask() {
        // Same rule as an activity outcome (SPEC §6.2): the in-flight worker replays a history without it.
        WorkflowState signal = WorkflowState.replay(history(prefix(
                new WorkflowTaskScheduled(), new WorkflowTaskStarted(5, "w"),
                new SignalReceived("approve", YES, null))));
        assertThat(signal.hasEventsUnseenByWorkflowTask()).isTrue();

        WorkflowState timer = WorkflowState.replay(history(prefix(
                new TimerStarted(1, HOUR),
                new WorkflowTaskScheduled(), new WorkflowTaskStarted(6, "w"),
                new TimerFired(1))));
        assertThat(timer.hasEventsUnseenByWorkflowTask()).isTrue();
    }

    @Test
    void signalBeforeTheWorkflowTaskStartsIsSeenByIt() {
        WorkflowState state = WorkflowState.replay(history(prefix(
                new WorkflowTaskScheduled(), new SignalReceived("approve", YES, null))));

        assertThat(state.hasEventsUnseenByWorkflowTask()).isFalse();
    }

    @Test
    void eventsValidateTheirOwnFields() {
        assertThatThrownBy(() -> new TimerStarted(0, HOUR)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TimerStarted(1, Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TimerStarted(1, null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TimerFired(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TimerCanceled(-1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SignalReceived(" ", null, null)).isInstanceOf(IllegalArgumentException.class);
    }

    private static void assertIllegal(List<RecordedEvent> history, String messageFragment) {
        assertThatThrownBy(() -> WorkflowState.replay(history))
                .isInstanceOf(IllegalTransitionException.class)
                .hasMessageContaining(messageFragment);
    }
}
