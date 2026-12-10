package dev.conductor.core.decide;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.conductor.core.ActivityOptions;
import dev.conductor.core.Failure;
import dev.conductor.core.Payload;
import dev.conductor.core.command.CompleteWorkflow;
import dev.conductor.core.command.FailWorkflow;
import dev.conductor.core.command.ScheduleActivity;
import dev.conductor.core.history.ActivityTaskCompleted;
import dev.conductor.core.history.ActivityTaskScheduled;
import dev.conductor.core.history.HistoryEvent;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.WorkflowExecutionCompleted;
import dev.conductor.core.history.WorkflowExecutionFailed;
import dev.conductor.core.history.WorkflowExecutionStarted;
import dev.conductor.core.history.WorkflowTaskCompleted;
import dev.conductor.core.history.WorkflowTaskFailed;
import dev.conductor.core.history.WorkflowTaskScheduled;
import dev.conductor.core.history.WorkflowTaskStarted;
import dev.conductor.core.history.WorkflowTaskTimedOut;
import dev.conductor.core.state.WorkflowState;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class WorkflowDecisionsTest {

    private static final Payload RESULT = new Payload("\"ok\"");
    private static final Failure BOOM = new Failure("Boom", "boom");

    /** Replays the given events and then applies the decided events too, proving they're legal. */
    private static WorkflowState stateOf(HistoryEvent... events) {
        WorkflowState state = WorkflowState.empty();
        for (HistoryEvent e : events) {
            state.apply(new RecordedEvent(state.lastSeq() + 1, Instant.EPOCH, e));
        }
        return state;
    }

    private static void applyAll(WorkflowState state, List<HistoryEvent> events) {
        for (HistoryEvent e : events) {
            state.apply(new RecordedEvent(state.lastSeq() + 1, Instant.EPOCH, e));
        }
    }

    private static WorkflowState inFlightWorkflowTask() {
        return stateOf(new WorkflowExecutionStarted("W", "q", null),
                new WorkflowTaskScheduled(),
                new WorkflowTaskStarted(2, "w"));
    }

    private static ScheduleActivity scheduleActivity(long seq) {
        return new ScheduleActivity(seq, "callLlm", null, null, ActivityOptions.defaults());
    }

    @Test
    void completingAWorkflowTaskRecordsCompletionThenOneEventPerCommand() {
        WorkflowState state = inFlightWorkflowTask();

        List<HistoryEvent> events = WorkflowDecisions.completeWorkflowTask(state,
                List.of(scheduleActivity(1), scheduleActivity(2)));

        assertThat(events).containsExactly(
                new WorkflowTaskCompleted(2, 3),
                new ActivityTaskScheduled(1, "callLlm", "q", null, ActivityOptions.defaults()),
                new ActivityTaskScheduled(2, "callLlm", "q", null, ActivityOptions.defaults()));
        applyAll(state, events);
    }

    @Test
    void activityDefaultsToTheWorkflowsTaskQueue() {
        List<HistoryEvent> events = WorkflowDecisions.completeWorkflowTask(inFlightWorkflowTask(),
                List.of(new ScheduleActivity(1, "callLlm", "gpu-workers", null, ActivityOptions.defaults()),
                        scheduleActivity(2)));

        assertThat(((ActivityTaskScheduled) events.get(1)).taskQueue()).isEqualTo("gpu-workers");
        assertThat(((ActivityTaskScheduled) events.get(2)).taskQueue()).isEqualTo("q");
    }

    @Test
    void completeAndFailCommandsCloseTheWorkflow() {
        assertThat(WorkflowDecisions.completeWorkflowTask(inFlightWorkflowTask(),
                List.of(new CompleteWorkflow(RESULT))))
                .containsExactly(new WorkflowTaskCompleted(2, 3), new WorkflowExecutionCompleted(RESULT));

        assertThat(WorkflowDecisions.completeWorkflowTask(inFlightWorkflowTask(),
                List.of(new FailWorkflow(BOOM))))
                .containsExactly(new WorkflowTaskCompleted(2, 3), new WorkflowExecutionFailed(BOOM));
    }

    @Test
    void commandsAfterATerminalCommandAreRejected() {
        assertThatThrownBy(() -> WorkflowDecisions.completeWorkflowTask(inFlightWorkflowTask(),
                List.of(new CompleteWorkflow(RESULT), scheduleActivity(1))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("terminal");
    }

    @Test
    void completingRequiresAStartedWorkflowTask() {
        WorkflowState scheduledOnly = stateOf(new WorkflowExecutionStarted("W", "q", null), new WorkflowTaskScheduled());

        assertThatThrownBy(() -> WorkflowDecisions.completeWorkflowTask(scheduledOnly, List.of()))
                .isInstanceOf(IllegalStateException.class);
    }

    @Nested
    class OneOutstandingWorkflowTask {

        /** Workflow task in flight with one activity already scheduled by an earlier task. */
        private WorkflowState inFlightWithOpenActivity() {
            return stateOf(new WorkflowExecutionStarted("W", "q", null),
                    new WorkflowTaskScheduled(),                                          // 2
                    new WorkflowTaskStarted(2, "w"),                                      // 3
                    new WorkflowTaskCompleted(2, 3),                                      // 4
                    new ActivityTaskScheduled(1, "a", "q", null, ActivityOptions.defaults()), // 5
                    new ActivityTaskScheduled(2, "a", "q", null, ActivityOptions.defaults()), // 6
                    new ActivityTaskCompleted(5, RESULT, 1),                              // 7
                    new WorkflowTaskScheduled(),                                          // 8
                    new WorkflowTaskStarted(8, "w"));                                     // 9
        }

        @Test
        void activityOutcomeWithNoOpenWorkflowTaskSchedulesOne() {
            WorkflowState state = stateOf(new WorkflowExecutionStarted("W", "q", null),
                    new WorkflowTaskScheduled(), new WorkflowTaskStarted(2, "w"),
                    new WorkflowTaskCompleted(2, 3),
                    new ActivityTaskScheduled(1, "a", "q", null, ActivityOptions.defaults()));

            List<HistoryEvent> events = WorkflowDecisions.recordActivityOutcome(state,
                    new ActivityTaskCompleted(5, RESULT, 1));

            assertThat(events).containsExactly(new ActivityTaskCompleted(5, RESULT, 1), new WorkflowTaskScheduled());
        }

        @Test
        void activityOutcomeWhileAWorkflowTaskIsInFlightDoesNotScheduleASecondOne() {
            WorkflowState state = inFlightWithOpenActivity();

            List<HistoryEvent> events = WorkflowDecisions.recordActivityOutcome(state,
                    new ActivityTaskCompleted(6, RESULT, 1));

            assertThat(events).containsExactly(new ActivityTaskCompleted(6, RESULT, 1));
            applyAll(state, events);
            assertThat(state.hasEventsUnseenByWorkflowTask()).isTrue();
        }

        @Test
        void completingTheInFlightTaskThenSchedulesExactlyOneFollowUp() {
            WorkflowState state = inFlightWithOpenActivity();
            applyAll(state, WorkflowDecisions.recordActivityOutcome(state, new ActivityTaskCompleted(6, RESULT, 1)));

            List<HistoryEvent> events = WorkflowDecisions.completeWorkflowTask(state, List.of());

            assertThat(events).containsExactly(new WorkflowTaskCompleted(8, 9), new WorkflowTaskScheduled());
            applyAll(state, events);
            assertThat(state.hasEventsUnseenByWorkflowTask()).isFalse();
        }

        @Test
        void noFollowUpWhenTheWorkflowTaskClosesTheWorkflow() {
            WorkflowState state = inFlightWithOpenActivity();
            applyAll(state, WorkflowDecisions.recordActivityOutcome(state, new ActivityTaskCompleted(6, RESULT, 1)));

            List<HistoryEvent> events = WorkflowDecisions.completeWorkflowTask(state,
                    List.of(new CompleteWorkflow(RESULT)));

            assertThat(events).containsExactly(new WorkflowTaskCompleted(8, 9), new WorkflowExecutionCompleted(RESULT));
        }

        @Test
        void noFollowUpWhenNothingNewHappened() {
            WorkflowState state = inFlightWithOpenActivity();

            assertThat(WorkflowDecisions.completeWorkflowTask(state, List.of()))
                    .containsExactly(new WorkflowTaskCompleted(8, 9));
        }

        @Test
        void activityOutcomeForAScheduledButNotStartedTaskNeedsNoFollowUp() {
            // The worker that eventually polls the task will read the full history, including this event.
            WorkflowState state = stateOf(new WorkflowExecutionStarted("W", "q", null),
                    new WorkflowTaskScheduled(), new WorkflowTaskStarted(2, "w"),
                    new WorkflowTaskCompleted(2, 3),
                    new ActivityTaskScheduled(1, "a", "q", null, ActivityOptions.defaults()),
                    new ActivityTaskScheduled(2, "a", "q", null, ActivityOptions.defaults()),
                    new ActivityTaskCompleted(5, RESULT, 1),
                    new WorkflowTaskScheduled());

            List<HistoryEvent> events = WorkflowDecisions.recordActivityOutcome(state,
                    new ActivityTaskCompleted(6, RESULT, 1));

            assertThat(events).containsExactly(new ActivityTaskCompleted(6, RESULT, 1));
            applyAll(state, events);
            assertThat(state.hasEventsUnseenByWorkflowTask()).isFalse();
        }
    }

    @Test
    void failedOrTimedOutWorkflowTaskIsRescheduled() {
        assertThat(WorkflowDecisions.failWorkflowTask(inFlightWorkflowTask(), BOOM))
                .containsExactly(new WorkflowTaskFailed(2, 3, BOOM), new WorkflowTaskScheduled());
        assertThat(WorkflowDecisions.timeOutWorkflowTask(inFlightWorkflowTask()))
                .containsExactly(new WorkflowTaskTimedOut(2, 3), new WorkflowTaskScheduled());
    }

    @Test
    void consecutiveWorkflowTaskFailuresAreCountedAndResetOnSuccess() {
        WorkflowState state = inFlightWorkflowTask();
        applyAll(state, WorkflowDecisions.failWorkflowTask(state, BOOM));
        applyAll(state, List.of(new WorkflowTaskStarted(state.lastSeq(), "w")));
        applyAll(state, WorkflowDecisions.timeOutWorkflowTask(state));

        assertThat(state.consecutiveWorkflowTaskFailures()).isEqualTo(2);

        applyAll(state, List.of(new WorkflowTaskStarted(state.lastSeq(), "w")));
        applyAll(state, WorkflowDecisions.completeWorkflowTask(state, List.of()));

        assertThat(state.consecutiveWorkflowTaskFailures()).isZero();
    }
}
