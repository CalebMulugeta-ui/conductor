package dev.conductor.core.state;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.conductor.core.ActivityOptions;
import dev.conductor.core.Failure;
import dev.conductor.core.Payload;
import dev.conductor.core.WorkflowStatus;
import dev.conductor.core.history.ActivityTaskCompleted;
import dev.conductor.core.history.ActivityTaskFailed;
import dev.conductor.core.history.ActivityTaskScheduled;
import dev.conductor.core.history.ActivityTaskTimedOut;
import dev.conductor.core.history.HistoryEvent;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.TimeoutType;
import dev.conductor.core.history.WorkflowExecutionCompleted;
import dev.conductor.core.history.WorkflowExecutionFailed;
import dev.conductor.core.history.WorkflowExecutionStarted;
import dev.conductor.core.history.WorkflowTaskCompleted;
import dev.conductor.core.history.WorkflowTaskFailed;
import dev.conductor.core.history.WorkflowTaskScheduled;
import dev.conductor.core.history.WorkflowTaskStarted;
import dev.conductor.core.history.WorkflowTaskTimedOut;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class WorkflowStateTest {

    private static final Payload INPUT = new Payload("{\"topic\":\"agents\"}");
    private static final Payload RESULT = new Payload("\"done\"");
    private static final Failure BOOM = new Failure("RuntimeException", "boom");

    /** Builds a history, assigning contiguous seqs 1..n automatically. */
    private static List<RecordedEvent> history(HistoryEvent... events) {
        List<RecordedEvent> recorded = new ArrayList<>();
        for (int i = 0; i < events.length; i++) {
            recorded.add(new RecordedEvent(i + 1, Instant.EPOCH, events[i]));
        }
        return recorded;
    }

    private static WorkflowExecutionStarted started() {
        return new WorkflowExecutionStarted("ResearchWorkflow", "research", INPUT);
    }

    private static ActivityTaskScheduled activity(long activitySeq) {
        return new ActivityTaskScheduled(activitySeq, "callLlm", "research", INPUT, ActivityOptions.defaults());
    }

    @Nested
    class LegalHistories {

        @Test
        void emptyStateIsNotStarted() {
            WorkflowState state = WorkflowState.empty();

            assertThat(state.isStarted()).isFalse();
            assertThat(state.lastSeq()).isZero();
        }

        @Test
        void startedEventProducesRunningWorkflow() {
            WorkflowState state = WorkflowState.replay(history(started()));

            assertThat(state.status()).isEqualTo(WorkflowStatus.RUNNING);
            assertThat(state.workflowType()).isEqualTo("ResearchWorkflow");
            assertThat(state.taskQueue()).isEqualTo("research");
            assertThat(state.input()).isEqualTo(INPUT);
            assertThat(state.lastSeq()).isEqualTo(1);
            assertThat(state.workflowTask()).isEmpty();
        }

        @Test
        void startedEventCarriesTheTraceContextEveryLaterStepJoins() {
            var context = java.util.Map.of("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01");
            WorkflowState state = WorkflowState.replay(history(
                    new WorkflowExecutionStarted("ResearchWorkflow", "research", INPUT, context)));

            assertThat(state.traceContext()).isEqualTo(context);
            assertThat(WorkflowState.replay(history(started())).traceContext()).isEmpty();
        }

        @Test
        void fullHappyPathEndsCompletedWithResult() {
            WorkflowState state = WorkflowState.replay(history(
                    started(),                                   // 1
                    new WorkflowTaskScheduled(),                 // 2
                    new WorkflowTaskStarted(2, "worker-1"),      // 3
                    new WorkflowTaskCompleted(2, 3),             // 4
                    activity(1),                                 // 5
                    new ActivityTaskCompleted(5, RESULT, 1),     // 6
                    new WorkflowTaskScheduled(),                 // 7
                    new WorkflowTaskStarted(7, "worker-1"),      // 8
                    new WorkflowTaskCompleted(7, 8),             // 9
                    new WorkflowExecutionCompleted(RESULT)));    // 10

            assertThat(state.status()).isEqualTo(WorkflowStatus.COMPLETED);
            assertThat(state.result()).isEqualTo(RESULT);
            assertThat(state.isClosed()).isTrue();
            assertThat(state.openActivities()).isEmpty();
            assertThat(state.lastSeq()).isEqualTo(10);
        }

        @Test
        void scheduledWorkflowTaskIsTrackedUntilCompleted() {
            WorkflowState scheduled = WorkflowState.replay(history(started(), new WorkflowTaskScheduled()));
            assertThat(scheduled.workflowTask()).contains(new WorkflowTaskState(2, null));

            WorkflowState inFlight = WorkflowState.replay(history(
                    started(), new WorkflowTaskScheduled(), new WorkflowTaskStarted(2, "w")));
            assertThat(inFlight.workflowTask()).contains(new WorkflowTaskState(2, 3L));

            WorkflowState done = WorkflowState.replay(history(
                    started(), new WorkflowTaskScheduled(), new WorkflowTaskStarted(2, "w"),
                    new WorkflowTaskCompleted(2, 3)));
            assertThat(done.workflowTask()).isEmpty();
        }

        @Test
        void failedWorkflowTaskClosesItSoAnotherCanBeScheduled() {
            WorkflowState state = WorkflowState.replay(history(
                    started(), new WorkflowTaskScheduled(), new WorkflowTaskStarted(2, "w"),
                    new WorkflowTaskFailed(2, 3, BOOM),
                    new WorkflowTaskScheduled()));

            assertThat(state.workflowTask()).contains(new WorkflowTaskState(5, null));
        }

        @Test
        void timedOutWorkflowTaskClosesItSoAnotherCanBeScheduled() {
            WorkflowState state = WorkflowState.replay(history(
                    started(), new WorkflowTaskScheduled(), new WorkflowTaskStarted(2, "w"),
                    new WorkflowTaskTimedOut(2, 3),
                    new WorkflowTaskScheduled()));

            assertThat(state.workflowTask()).contains(new WorkflowTaskState(5, null));
        }

        @Test
        void scheduledActivityIsOpenUntilItCompletesFailsOrTimesOut() {
            List<RecordedEvent> base = history(
                    started(), new WorkflowTaskScheduled(), new WorkflowTaskStarted(2, "w"),
                    new WorkflowTaskCompleted(2, 3), activity(1), activity(2), activity(3));

            WorkflowState open = WorkflowState.replay(base);
            assertThat(open.openActivities()).containsOnlyKeys(5L, 6L, 7L);
            assertThat(open.openActivities().get(5L).activityType()).isEqualTo("callLlm");

            WorkflowState state = WorkflowState.replay(base);
            state.apply(new RecordedEvent(8, Instant.EPOCH, new ActivityTaskCompleted(5, RESULT, 1)));
            state.apply(new RecordedEvent(9, Instant.EPOCH, new ActivityTaskFailed(6, BOOM, 3)));
            state.apply(new RecordedEvent(10, Instant.EPOCH,
                    new ActivityTaskTimedOut(7, TimeoutType.SCHEDULE_TO_CLOSE)));

            assertThat(state.openActivities()).isEmpty();
        }

        @Test
        void failCommandEndsWorkflowFailed() {
            WorkflowState state = WorkflowState.replay(history(
                    started(), new WorkflowTaskScheduled(), new WorkflowTaskStarted(2, "w"),
                    new WorkflowTaskCompleted(2, 3),
                    new WorkflowExecutionFailed(BOOM)));

            assertThat(state.status()).isEqualTo(WorkflowStatus.FAILED);
            assertThat(state.failure()).isEqualTo(BOOM);
            assertThat(state.isClosed()).isTrue();
        }

        @Test
        void workflowTaskCanBeScheduledRightAfterACommandBatch() {
            // An activity completed while the workflow task was in flight: after the task completes,
            // the engine immediately schedules another one (SPEC §6.2).
            WorkflowState state = WorkflowState.replay(history(
                    started(), new WorkflowTaskScheduled(), new WorkflowTaskStarted(2, "w"),
                    new WorkflowTaskCompleted(2, 3), activity(1),
                    new WorkflowTaskScheduled()));

            assertThat(state.workflowTask()).contains(new WorkflowTaskState(6, null));
        }
    }

    @Nested
    class IllegalHistories {

        @Test
        void firstEventMustBeWorkflowExecutionStarted() {
            assertIllegal(history(new WorkflowTaskScheduled()), "first event");
        }

        @Test
        void workflowCannotBeStartedTwice() {
            assertIllegal(history(started(), started()), "already started");
        }

        @Test
        void seqMustBeContiguous() {
            WorkflowState state = WorkflowState.replay(history(started()));

            assertThatThrownBy(() -> state.apply(new RecordedEvent(3, Instant.EPOCH, new WorkflowTaskScheduled())))
                    .isInstanceOf(IllegalTransitionException.class)
                    .hasMessageContaining("expected seq 2");
        }

        @Test
        void duplicateSeqIsRejected() {
            WorkflowState state = WorkflowState.replay(history(started()));

            assertThatThrownBy(() -> state.apply(new RecordedEvent(1, Instant.EPOCH, new WorkflowTaskScheduled())))
                    .isInstanceOf(IllegalTransitionException.class)
                    .hasMessageContaining("expected seq 2");
        }

        @Test
        void onlyOneWorkflowTaskCanBeOpenAtATime() {
            assertIllegal(history(started(), new WorkflowTaskScheduled(), new WorkflowTaskScheduled()),
                    "already open");
        }

        @Test
        void workflowTaskStartedMustReferenceTheScheduledTask() {
            assertIllegal(history(started(), new WorkflowTaskScheduled(), new WorkflowTaskStarted(99, "w")),
                    "scheduled workflow task");
        }

        @Test
        void workflowTaskCannotStartTwice() {
            assertIllegal(history(started(), new WorkflowTaskScheduled(),
                    new WorkflowTaskStarted(2, "w"), new WorkflowTaskStarted(2, "w")), "already started");
        }

        @Test
        void workflowTaskCompletedRequiresAStartedTask() {
            assertIllegal(history(started(), new WorkflowTaskScheduled(), new WorkflowTaskCompleted(2, 3)),
                    "started workflow task");
        }

        @Test
        void workflowTaskTimedOutRequiresAStartedTask() {
            assertIllegal(history(started(), new WorkflowTaskTimedOut(2, 3)), "started workflow task");
        }

        @Test
        void commandEventsMustFollowAWorkflowTaskCompletion() {
            // Commands only come from a completed workflow task; anything else means an engine bug.
            assertIllegal(history(started(), activity(1)), "command");
            assertIllegal(history(started(), new WorkflowExecutionCompleted(RESULT)), "command");
            assertIllegal(history(started(), new WorkflowExecutionFailed(BOOM)), "command");
        }

        @Test
        void commandBatchEndsAtTheFirstNonCommandEvent() {
            assertIllegal(history(
                    started(), new WorkflowTaskScheduled(), new WorkflowTaskStarted(2, "w"),
                    new WorkflowTaskCompleted(2, 3), activity(1),
                    new ActivityTaskCompleted(5, RESULT, 1),
                    activity(2)), "command");
        }

        @Test
        void activitySeqCannotBeReused() {
            assertIllegal(history(
                    started(), new WorkflowTaskScheduled(), new WorkflowTaskStarted(2, "w"),
                    new WorkflowTaskCompleted(2, 3), activity(1), activity(1)), "activitySeq 1");
        }

        @Test
        void activityResultMustReferenceAnOpenActivity() {
            assertIllegal(history(started(), new ActivityTaskCompleted(42, RESULT, 1)), "open activity");
            assertIllegal(history(started(), new ActivityTaskFailed(42, BOOM, 1)), "open activity");
            assertIllegal(history(started(), new ActivityTaskTimedOut(42, TimeoutType.HEARTBEAT)), "open activity");
        }

        @Test
        void activityCannotCompleteTwice() {
            assertIllegal(history(
                    started(), new WorkflowTaskScheduled(), new WorkflowTaskStarted(2, "w"),
                    new WorkflowTaskCompleted(2, 3), activity(1),
                    new ActivityTaskCompleted(5, RESULT, 1),
                    new ActivityTaskCompleted(5, RESULT, 1)), "open activity");
        }

        @Test
        void noEventsAreAllowedAfterTheWorkflowCloses() {
            assertIllegal(history(
                    started(), new WorkflowTaskScheduled(), new WorkflowTaskStarted(2, "w"),
                    new WorkflowTaskCompleted(2, 3), new WorkflowExecutionCompleted(RESULT),
                    new WorkflowTaskScheduled()), "closed");
        }

        @Test
        void failedEventIsNotAppliedToState() {
            WorkflowState state = WorkflowState.replay(history(started(), new WorkflowTaskScheduled()));

            assertThatThrownBy(() -> state.apply(new RecordedEvent(3, Instant.EPOCH, new WorkflowTaskScheduled())))
                    .isInstanceOf(IllegalTransitionException.class);

            // A rejected event must leave state untouched, so callers can rely on it after a rejection.
            assertThat(state.lastSeq()).isEqualTo(2);
            assertThat(state.workflowTask()).contains(new WorkflowTaskState(2, null));
        }

        private void assertIllegal(List<RecordedEvent> history, String messageFragment) {
            assertThatThrownBy(() -> WorkflowState.replay(history))
                    .isInstanceOf(IllegalTransitionException.class)
                    .hasMessageContaining(messageFragment);
        }
    }
}
