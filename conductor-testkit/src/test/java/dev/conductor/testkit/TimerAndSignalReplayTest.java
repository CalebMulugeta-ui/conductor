package dev.conductor.testkit;

import static org.assertj.core.api.Assertions.assertThat;

import dev.conductor.proto.v1.Command;
import dev.conductor.proto.v1.HistoryEvent;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/**
 * Replay rules for sleep and wait-for-signal (SPEC §6.7, §6.8), against hand-built histories. The core
 * property: the outcome of a wait is a pure function of history, so every replay agrees with the first.
 */
class TimerAndSignalReplayTest {

    private static final Duration HOUR = Duration.ofHours(1);

    /** draft (seq 1) → wait for "approve" with a 1h timeout (seq 2) → publish or escalate (seq 3). */
    private static final WorkflowFunction APPROVAL = (ctx, input) -> {
        String draft = ctx.executeActivity("draft", input);
        Optional<String> approval = ctx.waitForSignal("approve", HOUR);
        if (approval.isEmpty()) {
            return ctx.executeActivity("escalate", draft);
        }
        return ctx.executeActivity("publish", approval.get());
    };

    private final List<HistoryEvent> history = new ArrayList<>();

    private TimerAndSignalReplayTest e(String type, String attributesJson) {
        history.add(HistoryEvent.newBuilder().setSeq(history.size() + 1).setEventType(type)
                .setAttributesJson(attributesJson).build());
        return this;
    }

    private long lastSeq() {
        return history.size();
    }

    /** WorkflowTaskScheduled + WorkflowTaskStarted. */
    private TimerAndSignalReplayTest task() {
        e("WorkflowTaskScheduled", "{}");
        return e("WorkflowTaskStarted", "{\"scheduledSeq\":" + lastSeq() + ",\"workerIdentity\":\"w\"}");
    }

    /** WorkflowTaskCompleted for the task started at the last WorkflowTaskStarted. */
    private TimerAndSignalReplayTest completed() {
        long started = 0;
        for (HistoryEvent event : history) {
            if (event.getEventType().equals("WorkflowTaskStarted")) {
                started = event.getSeq();
            }
        }
        return e("WorkflowTaskCompleted", "{\"scheduledSeq\":" + (started - 1) + ",\"startedSeq\":" + started + "}");
    }

    private TimerAndSignalReplayTest begin() {
        return e("WorkflowExecutionStarted", "{\"workflowType\":\"Approval\",\"taskQueue\":\"q\",\"input\":\"topic\"}");
    }

    private TimerAndSignalReplayTest start() {
        return begin().task();
    }

    private TimerAndSignalReplayTest activity(long seq, String type) {
        return e("ActivityTaskScheduled", "{\"activitySeq\":" + seq + ",\"activityType\":\"" + type + "\"}");
    }

    private TimerAndSignalReplayTest activityDone(String resultJson) {
        long scheduled = 0;
        for (HistoryEvent event : history) {
            if (event.getEventType().equals("ActivityTaskScheduled")) {
                scheduled = event.getSeq();
            }
        }
        return e("ActivityTaskCompleted", "{\"scheduledSeq\":" + scheduled + ",\"result\":" + resultJson + ",\"attempt\":1}");
    }

    private TimerAndSignalReplayTest timer(long seq) {
        return e("TimerStarted", "{\"timerSeq\":" + seq + ",\"duration\":\"PT1H\"}");
    }

    private TimerAndSignalReplayTest fired(long seq) {
        return e("TimerFired", "{\"timerSeq\":" + seq + "}");
    }

    private TimerAndSignalReplayTest canceled(long seq) {
        return e("TimerCanceled", "{\"timerSeq\":" + seq + "}");
    }

    private TimerAndSignalReplayTest signal(String name, String payloadJson) {
        return e("SignalReceived", "{\"signalName\":\"" + name + "\",\"payload\":" + payloadJson + "}");
    }

    /** started → draft scheduled → draft done → second task in flight. Seqs 1-7. */
    private TimerAndSignalReplayTest draftDone() {
        return start().completed().activity(1, "draft").activityDone("\"d\"").task();
    }

    private List<String> replay(WorkflowFunction code) {
        WorkflowTaskResult result = WorkflowReplayer.replay(code, "wf-1", history);
        assertThat(result.failure()).as("workflow task failure").isNull();
        return result.commands().stream().map(TimerAndSignalReplayTest::describe).toList();
    }

    private String nonDeterminism(WorkflowFunction code) {
        WorkflowTaskResult result = WorkflowReplayer.replay(code, "wf-1", history);
        assertThat(result.failure()).as("expected a NonDeterminismError").isNotNull();
        assertThat(result.failure().getType()).isEqualTo("NonDeterminismError");
        return result.failure().getMessage();
    }

    static String describe(Command c) {
        return switch (c.getCommandCase()) {
            case SCHEDULE_ACTIVITY -> "activity " + c.getScheduleActivity().getActivitySeq() + " "
                    + c.getScheduleActivity().getActivityType() + " "
                    + c.getScheduleActivity().getInput().getData().toString(StandardCharsets.UTF_8);
            case START_TIMER -> "start timer " + c.getStartTimer().getTimerSeq() + " "
                    + c.getStartTimer().getDuration().getSeconds() + "s";
            case CANCEL_TIMER -> "cancel timer " + c.getCancelTimer().getTimerSeq();
            case COMPLETE_WORKFLOW -> "complete " + c.getCompleteWorkflow().getResult().getData()
                    .toString(StandardCharsets.UTF_8);
            case FAIL_WORKFLOW -> "fail " + c.getFailWorkflow().getFailure().getMessage();
            case COMMAND_NOT_SET -> "?";
        };
    }

    // ---------- wait for signal: the race ----------

    @Test
    void reachingTheWaitWithNoSignalStartsTheTimeoutTimer() {
        draftDone();

        assertThat(replay(APPROVAL)).containsExactly("start timer 2 3600s");
    }

    @Test
    void waitingWithTheTimerPendingProducesNoCommands() {
        draftDone().completed().timer(2).task();

        assertThat(replay(APPROVAL)).isEmpty();
    }

    @Test
    void signalBufferedBeforeTheWaitResolvesItWithoutATimerButStillUsesItsSeq() {
        // The signal arrived while the draft was running, before the code reached the wait.
        start().completed().activity(1, "draft")
                .signal("approve", "{\"by\":\"dana\"}")
                .activityDone("\"d\"").task();

        // No timer is needed, but publish is seq 3, not 2. If the wait used a seq only when it started a
        // timer, the numbering of every later step would depend on WHEN the signal arrived, and a replay
        // after a late signal would disagree with the original run.
        assertThat(replay(APPROVAL)).containsExactly("activity 3 publish {\"by\":\"dana\"}");
    }

    @Test
    void signalThatArrivesWhileTheTimerIsPendingWinsAndCancelsTheTimer() {
        draftDone().completed().timer(2)
                .signal("approve", "\"yes\"")
                .task();

        assertThat(replay(APPROVAL)).containsExactly("cancel timer 2", "activity 3 publish \"yes\"");
    }

    @Test
    void timerThatFiresFirstMeansTimeoutEvenIfTheSignalArrivesLater() {
        draftDone().completed().timer(2)
                .fired(2)
                .signal("approve", "\"too late\"")      // recorded after TimerFired: it loses
                .task();

        assertThat(replay(APPROVAL)).containsExactly("activity 3 escalate \"d\"");
    }

    @Test
    void signalRecordedWhileTheWaitingTaskWasInFlightStillWins() {
        // The worker reached the wait without seeing the signal (it arrived mid-task), so it started a
        // timer. The signal sits BEFORE TimerStarted in history; it is still earlier than any TimerFired,
        // so the next replay picks it. The first run never committed to an outcome (it only blocked).
        start().completed().activity(1, "draft").activityDone("\"d\"")
                .task()
                .signal("approve", "\"yes\"")             // arrives while the task is in flight
                .completed().timer(2)
                .task();                                  // the follow-up task the engine scheduled

        assertThat(replay(APPROVAL)).containsExactly("cancel timer 2", "activity 3 publish \"yes\"");
    }

    @Test
    void recordedCancelIsNotSentAgain() {
        draftDone().completed().timer(2).signal("approve", "\"yes\"")
                .task().completed().canceled(2).activity(3, "publish")
                .activityDone("\"published\"").task();

        assertThat(replay(APPROVAL)).containsExactly("complete \"published\"");
    }

    @Test
    void timerThatFiredWhileTheCancelWasInFlightIsNotCanceledAgain() {
        // The worker sent CancelTimer, but the timer fired first; the engine dropped the cancel. The signal
        // is still earlier in history than TimerFired, so replay keeps choosing the signal.
        draftDone().completed().timer(2).signal("approve", "\"yes\"")
                .task()
                .fired(2)                                 // fired while that task was in flight
                .completed().activity(3, "publish")       // no TimerCanceled: the engine dropped it
                .activityDone("\"published\"").task();

        assertThat(replay(APPROVAL)).containsExactly("complete \"published\"");
    }

    @Test
    void successiveWaitsConsumeSignalsInHistoryOrderAndIgnoreOtherNames() {
        WorkflowFunction twoVotes = (ctx, input) -> {
            String first = ctx.waitForSignal("vote");
            String second = ctx.waitForSignal("vote");
            return "[" + first + "," + second + "]";
        };
        begin().signal("vote", "1").signal("cancel", "\"x\"").signal("vote", "2").task();

        assertThat(replay(twoVotes)).containsExactly("complete [1,2]");
    }

    @Test
    void waitWithoutTimeoutBlocksWithNoCommandAndUsesNoSeq() {
        WorkflowFunction gate = (ctx, input) -> {
            ctx.waitForSignal("go");
            return ctx.executeActivity("work", null);
        };
        start();
        assertThat(replay(gate)).isEmpty();

        completed().signal("go", "null").task();
        assertThat(replay(gate)).containsExactly("activity 1 work ");
    }

    // ---------- sleep ----------

    @Test
    void sleepStartsATimerThenWaitsForItToFire() {
        WorkflowFunction nap = (ctx, input) -> {
            ctx.sleep(Duration.ofMinutes(5));
            return ctx.executeActivity("wake", null);
        };
        start();
        assertThat(replay(nap)).containsExactly("start timer 1 300s");

        completed().timer(1).task();
        assertThat(replay(nap)).isEmpty();

        completed().fired(1).task();
        assertThat(replay(nap)).containsExactly("activity 2 wake ");
    }

    // ---------- determinism ----------

    @Test
    void activityWhereHistoryRecordedATimerIsNonDeterministic() {
        draftDone().completed().timer(2).fired(2).task();
        WorkflowFunction v2 = (ctx, input) -> {
            ctx.executeActivity("draft", input);
            return ctx.executeActivity("publish", null);  // no wait any more
        };

        assertThat(nonDeterminism(v2)).contains("seq 2").contains("timer").contains("activity 'publish'");
    }

    @Test
    void timerWhereHistoryRecordedAnActivityIsNonDeterministic() {
        draftDone();
        WorkflowFunction v2 = (ctx, input) -> {
            ctx.sleep(HOUR);                               // seq 1 was the draft activity
            return null;
        };

        assertThat(nonDeterminism(v2)).contains("seq 1").contains("activity 'draft'").contains("timer");
    }

    @Test
    void recordedTimerThatIsNoLongerReachedIsNonDeterministic() {
        draftDone().completed().timer(2).task();
        WorkflowFunction v2 = (ctx, input) -> ctx.executeActivity("draft", input);

        assertThat(nonDeterminism(v2)).contains("timer").contains("seq 2").contains("no longer reaches");
    }
    // ---------- ReplayVerifier ----------

    @Test
    void verifierAcceptsAHistoryWhoseEveryDecisionReplaysIdentically() {
        // Includes the race where the engine dropped a CancelTimer because the timer had already fired.
        draftDone().completed().timer(2).signal("approve", "\"yes\"")
                .task().fired(2).completed().activity(3, "publish")
                .activityDone("\"published\"").task()
                .completed().e("WorkflowExecutionCompleted", "{\"result\": \"published\"}");

        assertThat(ReplayVerifier.mismatches(APPROVAL, "wf-1", history)).isEmpty();
    }

    @Test
    void verifierReportsAPastDecisionTheCodeNoLongerMakes() {
        // This history says the wait timed out and escalated, but the signal is recorded BEFORE TimerFired,
        // so the code (correctly) picks publish. A history like this means replay is not deterministic.
        draftDone().completed().timer(2).signal("approve", "\"yes\"").fired(2)
                .task().completed().activity(3, "escalate");

        // (No "cancel timer 2" in the replay: the timer had already fired, so that cancel is not expected.)
        assertThat(ReplayVerifier.mismatches(APPROVAL, "wf-1", history)).containsExactly(
                "workflow task started at seq 14: recorded [activity 3 escalate] but replay produced [activity 3 publish]");
    }
}
