package dev.conductor.server.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.conductor.core.history.ActivityTaskCompleted;
import dev.conductor.core.history.ActivityTaskFailed;
import dev.conductor.core.history.ActivityTaskTimedOut;
import dev.conductor.core.history.TimeoutType;
import dev.conductor.proto.v1.ActivityOptions;
import dev.conductor.proto.v1.CompleteActivityTaskRequest;
import dev.conductor.proto.v1.FailActivityTaskRequest;
import dev.conductor.proto.v1.Failure;
import dev.conductor.proto.v1.PollActivityTaskResponse;
import dev.conductor.proto.v1.RecordActivityHeartbeatRequest;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class ActivityRetryAndTimeoutIT extends WorkerProtocolSupport {

    private void fail(PollActivityTaskResponse task, String type, boolean nonRetryable) {
        stub().failActivityTask(FailActivityTaskRequest.newBuilder().setTaskToken(task.getTaskToken())
                .setFailure(Failure.newBuilder().setType(type).setMessage("boom").setNonRetryable(nonRetryable))
                .build());
    }

    /** Milliseconds until the activity task becomes visible again, measured by the database clock. */
    private long msUntilVisible(String workflowId) {
        return jdbc.sql("""
                        SELECT (extract(epoch FROM visible_at - now()) * 1000)::bigint
                        FROM tasks WHERE workflow_id = ? AND kind = 'ACTIVITY'
                        """)
                .param(workflowId).query(Long.class).single();
    }

    @Nested
    class Retries {

        @Test
        void activityThatFailsTwiceSucceedsOnTheThirdAttemptWithExponentialSpacing() {
            String id = workflowWithOneActivity(ActivityOptions.newBuilder().setRetryPolicy(retry(200, 5)).build());

            PollActivityTaskResponse attempt1 = pollActivityTask();
            assertThat(attempt1.getAttempt()).isEqualTo(1);
            fail(attempt1, "RateLimited", false);
            // 200ms * 2^0 = 200ms, +/-20% jitter -> [160, 240]; minus the few ms since the failure.
            assertThat(msUntilVisible(id)).isBetween(130L, 240L);

            PollActivityTaskResponse attempt2 = pollActivityTask();
            assertThat(attempt2.getAttempt()).isEqualTo(2);
            fail(attempt2, "RateLimited", false);
            // 200ms * 2^1 = 400ms -> [320, 480]
            assertThat(msUntilVisible(id)).isBetween(290L, 480L);

            PollActivityTaskResponse attempt3 = pollActivityTask();
            assertThat(attempt3.getAttempt()).isEqualTo(3);
            stub().completeActivityTask(CompleteActivityTaskRequest.newBuilder()
                    .setTaskToken(attempt3.getTaskToken()).setResult(payload("\"finally\"")).build());

            assertThat(lastEvent(id, ActivityTaskCompleted.class).attempt()).isEqualTo(3);
            // Failed attempts are not history events: only the final outcome is recorded.
            assertThat(eventTypes(id)).doesNotContain("ActivityTaskFailed");
        }

        @Test
        void retriesStopWhenMaximumAttemptsIsReached() {
            String id = workflowWithOneActivity(ActivityOptions.newBuilder().setRetryPolicy(retry(100, 2)).build());

            fail(pollActivityTask(), "E", false);
            fail(pollActivityTask(), "E", false);

            ActivityTaskFailed failed = lastEvent(id, ActivityTaskFailed.class);
            assertThat(failed.attempt()).isEqualTo(2);
            assertThat(failed.failure().type()).isEqualTo("E");
            assertThat(eventTypes(id)).endsWith("ActivityTaskFailed", "WorkflowTaskScheduled");
        }

        @Test
        void errorMarkedNonRetryableByTheActivityFailsImmediately() {
            String id = workflowWithOneActivity(ActivityOptions.newBuilder().setRetryPolicy(retry(100, 5)).build());

            fail(pollActivityTask(), "InvalidInput", true);

            assertThat(lastEvent(id, ActivityTaskFailed.class).attempt()).isEqualTo(1);
        }

        @Test
        void errorTypeListedAsNonRetryableInThePolicyFailsImmediately() {
            String id = workflowWithOneActivity(
                    ActivityOptions.newBuilder().setRetryPolicy(retry(100, 5, "BadApiKey")).build());

            fail(pollActivityTask(), "BadApiKey", false);

            assertThat(lastEvent(id, ActivityTaskFailed.class).attempt()).isEqualTo(1);
        }
    }

    @Nested
    class Timeouts {

        @Test
        void startToCloseTimeoutEndsTheActivityWhenNoRetriesRemain() {
            String id = workflowWithOneActivity(ActivityOptions.newBuilder()
                    .setStartToCloseTimeout(millis(300)).setRetryPolicy(retry(100, 1)).build());

            pollActivityTask(); // the worker "crashes": never completes

            assertThat(awaitEvent(id, ActivityTaskTimedOut.class).timeoutType()).isEqualTo(TimeoutType.START_TO_CLOSE);
        }

        @Test
        void startToCloseTimeoutIsRetriedLikeAFailure() {
            workflowWithOneActivity(ActivityOptions.newBuilder()
                    .setStartToCloseTimeout(millis(300)).setRetryPolicy(retry(100, 3)).build());

            pollActivityTask(); // abandoned

            PollActivityTaskResponse retry = pollActivityTask(); // long-polls until timeout + backoff pass
            assertThat(retry.getAttempt()).isEqualTo(2);
        }

        @Test
        void heartbeatsKeepALongActivityAliveAndStoppingThemTimesItOut() throws Exception {
            String id = workflowWithOneActivity(ActivityOptions.newBuilder()
                    .setStartToCloseTimeout(millis(30_000)).setHeartbeatTimeout(millis(500))
                    .setRetryPolicy(retry(100, 1)).build());
            PollActivityTaskResponse task = pollActivityTask();

            AtomicInteger beats = new AtomicInteger();
            ScheduledExecutorService heart = Executors.newSingleThreadScheduledExecutor();
            heart.scheduleAtFixedRate(() -> {
                stub().recordActivityHeartbeat(RecordActivityHeartbeatRequest.newBuilder()
                        .setTaskToken(task.getTaskToken()).build());
                beats.incrementAndGet();
            }, 0, 150, TimeUnit.MILLISECONDS);

            // ~1.5s of heartbeating: three times longer than the 500ms heartbeat timeout.
            await().atMost(Duration.ofSeconds(5)).until(() -> beats.get() >= 10);
            assertThat(lastEvent(id, ActivityTaskTimedOut.class)).as("alive while heartbeating").isNull();

            heart.shutdownNow();
            assertThat(awaitEvent(id, ActivityTaskTimedOut.class).timeoutType()).isEqualTo(TimeoutType.HEARTBEAT);
        }

        @Test
        void heartbeatDetailsAreHandedToTheNextAttempt() throws Exception {
            workflowWithOneActivity(ActivityOptions.newBuilder().setRetryPolicy(retry(100, 3)).build());
            PollActivityTaskResponse attempt1 = pollActivityTask();
            stub().recordActivityHeartbeat(RecordActivityHeartbeatRequest.newBuilder()
                    .setTaskToken(attempt1.getTaskToken()).setDetails(payload("{\"processedPages\":40}")).build());
            fail(attempt1, "Crash", false);

            PollActivityTaskResponse attempt2 = pollActivityTask();

            assertThat(new ObjectMapper().readTree(text(attempt2.getHeartbeatDetails())).get("processedPages").asInt())
                    .isEqualTo(40);
        }

        /**
         * The zombie-worker scenario fencing exists for. Attempt 1's worker stalls, its lease expires and the
         * SAME task row is re-leased to attempt 2. The task row's status is LEASED again, so only the lease
         * token tells the two workers apart.
         */
        @Test
        void zombieWorkerFromAnEarlierAttemptCannotCompleteTheRetry() {
            String id = workflowWithOneActivity(ActivityOptions.newBuilder()
                    .setStartToCloseTimeout(millis(300)).setRetryPolicy(retry(100, 3)).build());
            PollActivityTaskResponse zombie = pollActivityTask();
            PollActivityTaskResponse current = pollActivityTask(); // returns once attempt 1 timed out and retried
            assertThat(current.getAttempt()).isEqualTo(2);

            assertThatThrownBy(() -> stub().completeActivityTask(CompleteActivityTaskRequest.newBuilder()
                    .setTaskToken(zombie.getTaskToken()).setResult(payload("\"stale\"")).build()))
                    .isInstanceOfSatisfying(StatusRuntimeException.class,
                            e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION));

            stub().completeActivityTask(CompleteActivityTaskRequest.newBuilder()
                    .setTaskToken(current.getTaskToken()).setResult(payload("\"fresh\"")).build());
            ActivityTaskCompleted completed = lastEvent(id, ActivityTaskCompleted.class);
            assertThat(completed.attempt()).isEqualTo(2);
            assertThat(completed.result().json()).isEqualTo("\"fresh\"");
        }

        @Test
        void heartbeatAfterTheLeaseWasLostIsRejected() {
            String id = workflowWithOneActivity(ActivityOptions.newBuilder()
                    .setStartToCloseTimeout(millis(300)).setRetryPolicy(retry(100, 1)).build());
            PollActivityTaskResponse task = pollActivityTask();
            awaitEvent(id, ActivityTaskTimedOut.class);

            assertThatThrownBy(() -> stub().recordActivityHeartbeat(RecordActivityHeartbeatRequest.newBuilder()
                    .setTaskToken(task.getTaskToken()).build()))
                    .isInstanceOfSatisfying(StatusRuntimeException.class,
                            e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION));
        }

        @Test
        void scheduleToCloseTimesOutAnActivityNobodyPicksUp() {
            String id = workflowWithOneActivity(ActivityOptions.newBuilder()
                    .setScheduleToCloseTimeout(millis(500)).build());

            // No activity worker polls this queue.
            assertThat(awaitEvent(id, ActivityTaskTimedOut.class).timeoutType())
                    .isEqualTo(TimeoutType.SCHEDULE_TO_CLOSE);
        }

        @Test
        void scheduleToCloseCapsTheLeaseOfARunningAttempt() {
            String id = workflowWithOneActivity(ActivityOptions.newBuilder()
                    .setStartToCloseTimeout(millis(30_000)).setScheduleToCloseTimeout(millis(600))
                    .setRetryPolicy(retry(100, 0)).build());

            pollActivityTask(); // abandoned; start-to-close alone would wait 30s

            assertThat(awaitEvent(id, ActivityTaskTimedOut.class).timeoutType())
                    .isEqualTo(TimeoutType.SCHEDULE_TO_CLOSE);
        }
    }
}
