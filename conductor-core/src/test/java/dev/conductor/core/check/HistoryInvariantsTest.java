package dev.conductor.core.check;

import static org.assertj.core.api.Assertions.assertThat;

import dev.conductor.core.ActivityOptions;
import dev.conductor.core.Failure;
import dev.conductor.core.Payload;
import dev.conductor.core.history.ActivityTaskCompleted;
import dev.conductor.core.history.ActivityTaskFailed;
import dev.conductor.core.history.ActivityTaskScheduled;
import dev.conductor.core.history.HistoryEvent;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.SignalReceived;
import dev.conductor.core.history.TimerCanceled;
import dev.conductor.core.history.TimerFired;
import dev.conductor.core.history.TimerStarted;
import dev.conductor.core.history.WorkflowExecutionCompleted;
import dev.conductor.core.history.WorkflowExecutionStarted;
import dev.conductor.core.history.WorkflowTaskCompleted;
import dev.conductor.core.history.WorkflowTaskFailed;
import dev.conductor.core.history.WorkflowTaskScheduled;
import dev.conductor.core.history.WorkflowTaskStarted;
import dev.conductor.core.history.WorkflowTaskTimedOut;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class HistoryInvariantsTest {

    private static final Payload DATA = new Payload("{\"n\":1}");
    private static final Failure BOOM = new Failure("RuntimeException", "boom");

    private static List<RecordedEvent> history(HistoryEvent... events) {
        List<RecordedEvent> recorded = new ArrayList<>();
        for (int i = 0; i < events.length; i++) {
            recorded.add(new RecordedEvent(i + 1, Instant.EPOCH, events[i]));
        }
        return recorded;
    }

    private static WorkflowExecutionStarted started() {
        return new WorkflowExecutionStarted("Flow", "q", DATA);
    }

    private static ActivityTaskScheduled activity(long activitySeq) {
        return new ActivityTaskScheduled(activitySeq, "act", "q", DATA, ActivityOptions.defaults());
    }

    /** A realistic history with a timed-out workflow task, a failed one and a completed activity. */
    private static List<HistoryEvent> completedWorkflow() {
        return List.of(
                started(),                                        // 1
                new WorkflowTaskScheduled(),                      // 2
                new WorkflowTaskStarted(2, "w1"),                 // 3
                new WorkflowTaskTimedOut(2, 3),                   // 4  worker crashed
                new WorkflowTaskScheduled(),                      // 5
                new WorkflowTaskStarted(5, "w2"),                 // 6
                new WorkflowTaskCompleted(5, 6),                  // 7
                activity(1),                                      // 8
                new ActivityTaskCompleted(8, DATA, 2),            // 9  succeeded on attempt 2
                new WorkflowTaskScheduled(),                      // 10
                new WorkflowTaskStarted(10, "w2"),                // 11
                new WorkflowTaskFailed(10, 11, BOOM),             // 12
                new WorkflowTaskScheduled(),                      // 13
                new WorkflowTaskStarted(13, "w3"),                // 14
                new WorkflowTaskCompleted(13, 14),                // 15
                new WorkflowExecutionCompleted(DATA));            // 16
    }

    @Test
    void validHistoryHasNoViolations() {
        assertThat(HistoryInvariants.violations(history(completedWorkflow().toArray(HistoryEvent[]::new))))
                .isEmpty();
    }

    @Test
    void emptyHistoryIsAViolation() {
        assertThat(HistoryInvariants.violations(List.of())).containsExactly("history is empty");
    }

    @Test
    void gapInSeqsIsReported() {
        List<RecordedEvent> h = new ArrayList<>(history(started(), new WorkflowTaskScheduled()));
        h.add(new RecordedEvent(4, Instant.EPOCH, new WorkflowTaskStarted(2, "w")));

        assertThat(HistoryInvariants.violations(h)).anyMatch(v -> v.contains("seq 4: expected seq 3"));
    }

    @Test
    void duplicateSeqIsReported() {
        List<RecordedEvent> h = new ArrayList<>(history(started(), new WorkflowTaskScheduled()));
        h.add(new RecordedEvent(2, Instant.EPOCH, new WorkflowTaskScheduled()));

        assertThat(HistoryInvariants.violations(h)).anyMatch(v -> v.contains("seq 2: expected seq 3"));
    }

    @Test
    void historyMustStartWithWorkflowExecutionStarted() {
        assertThat(HistoryInvariants.violations(history(new WorkflowTaskScheduled())))
                .anyMatch(v -> v.contains("seq 1: first event must be WorkflowExecutionStarted"));
    }

    @Test
    void secondWorkflowExecutionStartedIsReported() {
        assertThat(HistoryInvariants.violations(history(started(), started())))
                .anyMatch(v -> v.contains("seq 2: duplicate WorkflowExecutionStarted"));
    }

    @Test
    void completingTwiceIsReported() {
        List<HistoryEvent> events = new ArrayList<>(completedWorkflow());
        events.add(new WorkflowExecutionCompleted(DATA));

        assertThat(HistoryInvariants.violations(history(events.toArray(HistoryEvent[]::new))))
                .anyMatch(v -> v.contains("seq 17: event after terminal event at seq 16"));
    }

    @Test
    void commandEventOutsideACommandBatchIsReported() {
        assertThat(HistoryInvariants.violations(history(started(), new WorkflowTaskScheduled(), activity(1))))
                .anyMatch(v -> v.contains("seq 3: command event ActivityTaskScheduled"));
    }

    @Test
    void reusedActivitySeqIsReported() {
        assertThat(HistoryInvariants.violations(history(
                started(), new WorkflowTaskScheduled(), new WorkflowTaskStarted(2, "w"),
                new WorkflowTaskCompleted(2, 3), activity(1), activity(1))))
                .anyMatch(v -> v.contains("seq 6: activitySeq 1 already scheduled at seq 5"));
    }

    @Test
    void activityCompletedTwiceIsReported() {
        assertThat(HistoryInvariants.violations(history(
                started(), new WorkflowTaskScheduled(), new WorkflowTaskStarted(2, "w"),
                new WorkflowTaskCompleted(2, 3), activity(1),
                new ActivityTaskCompleted(5, DATA, 1),
                new ActivityTaskCompleted(5, DATA, 2))))
                .anyMatch(v -> v.contains("seq 7: activity scheduled at seq 5 already closed at seq 6"));
    }

    @Test
    void outcomeForAnActivityThatWasNeverScheduledIsReported() {
        assertThat(HistoryInvariants.violations(history(
                started(), new WorkflowTaskScheduled(), new ActivityTaskFailed(2, BOOM, 1))))
                .anyMatch(v -> v.contains("seq 3: no ActivityTaskScheduled at seq 2"));
    }

    @Test
    void twoOpenWorkflowTasksAreReported() {
        assertThat(HistoryInvariants.violations(history(
                started(), new WorkflowTaskScheduled(), new WorkflowTaskScheduled())))
                .anyMatch(v -> v.contains("seq 3: workflow task scheduled at seq 2 is still open"));
    }

    @Test
    void workflowTaskStartedTwiceIsReported() {
        assertThat(HistoryInvariants.violations(history(
                started(), new WorkflowTaskScheduled(), new WorkflowTaskStarted(2, "a"),
                new WorkflowTaskStarted(2, "b"))))
                .anyMatch(v -> v.contains("seq 4: workflow task scheduled at seq 2 already started at seq 3"));
    }

    @Test
    void closingAWorkflowTaskThatIsNotStartedIsReported() {
        assertThat(HistoryInvariants.violations(history(
                started(), new WorkflowTaskScheduled(), new WorkflowTaskCompleted(2, 3))))
                .anyMatch(v -> v.contains("seq 3: WorkflowTaskCompleted does not match the started workflow task"));
    }

    @Test
    void violationsFromTheEngineReducerAreIncludedToo() {
        // Independent checks and the reducer should agree; a reducer rejection is reported with its prefix.
        assertThat(HistoryInvariants.violations(history(started(), started())))
                .anyMatch(v -> v.startsWith("reducer rejected history:"));
    }
    // ---------- timers and signals (M4) ----------

    private static final Duration MINUTE = Duration.ofMinutes(1);

    /** Seqs 1-4; a command batch is open at seq 5. */
    private static List<HistoryEvent> afterFirstTask(HistoryEvent... rest) {
        List<HistoryEvent> events = new ArrayList<>(List.of(started(), new WorkflowTaskScheduled(),
                new WorkflowTaskStarted(2, "w"), new WorkflowTaskCompleted(2, 3)));
        events.addAll(List.of(rest));
        return events;
    }

    private static List<String> violationsOf(List<HistoryEvent> events) {
        return HistoryInvariants.violations(history(events.toArray(HistoryEvent[]::new)));
    }

    @Test
    void signalRacingATimerHistoryIsValid() {
        assertThat(violationsOf(afterFirstTask(
                new TimerStarted(1, MINUTE),                      // 5  wait for "approve", 1 min timeout
                new SignalReceived("approve", DATA, "r1"),        // 6
                new WorkflowTaskScheduled(),                      // 7
                new WorkflowTaskStarted(7, "w"),                  // 8
                new WorkflowTaskCompleted(7, 8),                  // 9
                new TimerCanceled(1),                             // 10 signal won
                new WorkflowExecutionCompleted(DATA))))           // 11
                .isEmpty();
    }

    @Test
    void timerFiringTwiceIsReported() {
        assertThat(violationsOf(afterFirstTask(new TimerStarted(1, MINUTE), new TimerFired(1), new TimerFired(1))))
                .anyMatch(v -> v.startsWith("seq 7: timer 1 already closed at seq 6"));
    }

    @Test
    void firingACanceledTimerIsReported() {
        assertThat(violationsOf(afterFirstTask(new TimerStarted(1, MINUTE), new TimerCanceled(1), new TimerFired(1))))
                .anyMatch(v -> v.startsWith("seq 7: timer 1 already closed at seq 6"));
    }

    @Test
    void firingATimerThatNeverStartedIsReported() {
        assertThat(violationsOf(afterFirstTask(new TimerFired(3))))
                .anyMatch(v -> v.startsWith("seq 5: no TimerStarted for timer 3"));
    }

    @Test
    void reusedTimerSeqIsReported() {
        assertThat(violationsOf(afterFirstTask(new TimerStarted(1, MINUTE), new TimerStarted(1, MINUTE))))
                .anyMatch(v -> v.startsWith("seq 6: timerSeq 1 already started at seq 5"));
    }

    @Test
    void timerCommandsOutsideACommandBatchAreReported() {
        assertThat(violationsOf(List.of(started(), new TimerStarted(1, MINUTE))))
                .anyMatch(v -> v.startsWith("seq 2: command event TimerStarted outside a command batch"));
    }

    @Test
    void duplicateSignalRequestIdIsReported() {
        assertThat(violationsOf(List.of(started(),
                new SignalReceived("approve", DATA, "r1"),
                new SignalReceived("approve", DATA, "r1"))))
                .anyMatch(v -> v.startsWith("seq 3: signal requestId r1 already recorded at seq 2"));
    }

    @Test
    void signalAfterTheWorkflowClosedIsReported() {
        assertThat(violationsOf(afterFirstTask(new WorkflowExecutionCompleted(DATA),
                new SignalReceived("approve", DATA, null))))
                .anyMatch(v -> v.startsWith("seq 6: event after terminal event at seq 5"));
    }
}
