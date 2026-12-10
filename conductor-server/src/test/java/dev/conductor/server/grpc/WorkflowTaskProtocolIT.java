package dev.conductor.server.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import dev.conductor.core.WorkflowStatus;
import dev.conductor.core.history.WorkflowTaskFailed;
import dev.conductor.core.history.WorkflowTaskTimedOut;
import dev.conductor.proto.v1.Command;
import dev.conductor.proto.v1.CompleteActivityTaskRequest;
import dev.conductor.proto.v1.CompleteWorkflowCommand;
import dev.conductor.proto.v1.PollActivityTaskResponse;
import dev.conductor.proto.v1.PollWorkflowTaskRequest;
import dev.conductor.proto.v1.PollWorkflowTaskResponse;
import dev.conductor.proto.v1.TaskToken;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class WorkflowTaskProtocolIT extends WorkerProtocolSupport {

    @Test
    void pollReturnsTheFullHistoryAndRecordsWorkflowTaskStarted() {
        String id = startWorkflow();

        PollWorkflowTaskResponse task = pollWorkflowTask();

        assertThat(task.getWorkflowId()).isEqualTo(id);
        assertThat(task.getWorkflowType()).isEqualTo("TestWorkflow");
        assertThat(task.getHistoryList()).extracting(e -> e.getEventType()).containsExactly(
                "WorkflowExecutionStarted", "WorkflowTaskScheduled", "WorkflowTaskStarted");
        assertThat(task.getHistory(2).getAttributesJson()).contains("\"workerIdentity\":\"test-worker\"");
    }

    @Test
    void fullRoundTripScheduleActivityCompleteItThenCompleteWorkflow() {
        String id = startWorkflow();
        completeWorkflowTask(pollWorkflowTask().getTaskToken(), scheduleActivity(1, "callLlm", null));

        PollActivityTaskResponse activity = pollActivityTask();
        assertThat(activity.getWorkflowId()).isEqualTo(id);
        assertThat(activity.getActivityType()).isEqualTo("callLlm");
        assertThat(activity.getAttempt()).isEqualTo(1);
        assertThat(text(activity.getInput())).isEqualTo("{\"n\": 1}");
        assertThat(activity.getIdempotencyKey()).isEqualTo(id + "/1");
        assertThat(activity.getStartToCloseTimeout().getSeconds()).isEqualTo(60); // default

        stub().completeActivityTask(CompleteActivityTaskRequest.newBuilder()
                .setTaskToken(activity.getTaskToken()).setResult(payload("\"summary\"")).build());

        PollWorkflowTaskResponse second = pollWorkflowTask();
        assertThat(second.getHistoryList()).extracting(e -> e.getEventType()).contains("ActivityTaskCompleted");
        completeWorkflowTask(second.getTaskToken(), Command.newBuilder()
                .setCompleteWorkflow(CompleteWorkflowCommand.newBuilder().setResult(payload("{\"ok\":true}"))).build());

        assertThat(workflows.get(id).status()).isEqualTo(WorkflowStatus.COMPLETED);
        assertThat(workflows.get(id).result().json()).isEqualTo("{\"ok\": true}");
    }

    @Test
    void concurrentPollersEachLeaseADifferentTask() throws Exception {
        int n = 8;
        Set<String> started = new HashSet<>();
        for (int i = 0; i < n; i++) {
            started.add(startWorkflow());
        }

        List<Future<PollWorkflowTaskResponse>> polls = new ArrayList<>();
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < n; i++) {
                polls.add(pool.submit(this::pollWorkflowTask));
            }
        }

        Set<String> leased = new HashSet<>();
        for (Future<PollWorkflowTaskResponse> poll : polls) {
            leased.add(poll.get().getWorkflowId());
        }
        assertThat(leased).isEqualTo(started); // n polls, n distinct workflows: no task handed out twice
    }

    @Test
    void pollWithNoWorkReturnsEmptyBeforeTheClientDeadline() {
        long start = System.nanoTime();

        PollWorkflowTaskResponse response = stub().withDeadlineAfter(1500, TimeUnit.MILLISECONDS)
                .pollWorkflowTask(PollWorkflowTaskRequest.newBuilder().setTaskQueue(queue).build());

        long elapsedMs = (System.nanoTime() - start) / 1_000_000;
        assertThat(response.getTaskToken()).isEmpty();
        // Server shortened its 3s long poll to fit the client's 1.5s deadline (minus a safety margin).
        assertThat(elapsedMs).isBetween(700L, 1400L);
    }

    @Test
    void waitingPollIsWokenAsSoonAsWorkIsCommitted() throws Exception {
        CompletableFuture<PollWorkflowTaskResponse> poll =
                CompletableFuture.supplyAsync(this::pollWorkflowTask, Executors.newVirtualThreadPerTaskExecutor());
        // Deliberate pause (not a wait-for-condition): let the poll find nothing and start waiting, so this
        // test measures the wake-up path rather than the poll's first DB check.
        TimeUnit.MILLISECONDS.sleep(300);

        long start = System.nanoTime();
        String id = startWorkflow();
        PollWorkflowTaskResponse task = poll.get(5, TimeUnit.SECONDS);
        long latencyMs = (System.nanoTime() - start) / 1_000_000;

        assertThat(task.getWorkflowId()).isEqualTo(id);
        // The periodic re-check runs every 1s here; returning well before it proves the commit signal worked.
        assertThat(latencyMs).isLessThan(400);
    }

    /**
     * A timed-out workflow task is rescheduled as a NEW task row, so the stale token points at a row that is
     * already COMPLETED. (Same-row re-leasing, where the lease token itself is the fence, is covered by
     * ActivityRetryAndTimeoutIT.zombieWorkerFromAnEarlierAttemptCannotCompleteTheRetry.)
     */
    @Test
    void completionOfATimedOutWorkflowTaskIsRejected() {
        String id = startWorkflow();
        ByteString staleToken = pollWorkflowTask().getTaskToken();

        // Don't complete: the 1s lease expires, the reaper times the task out and reschedules it.
        awaitEvent(id, WorkflowTaskTimedOut.class);
        ByteString freshToken = pollWorkflowTask().getTaskToken();

        assertThatThrownBy(() -> completeWorkflowTask(staleToken))
                .isInstanceOfSatisfying(StatusRuntimeException.class,
                        e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION));
        completeWorkflowTask(freshToken); // the current lease holder succeeds
        assertThat(eventTypes(id)).endsWith("WorkflowTaskCompleted");
    }

    @Test
    void activityCompletingDuringAnInFlightWorkflowTaskYieldsExactlyOneFollowUp() {
        String id = startWorkflow();
        completeWorkflowTask(pollWorkflowTask().getTaskToken(),
                scheduleActivity(1, "a", null), scheduleActivity(2, "b", null));
        PollActivityTaskResponse first = pollActivityTask();
        PollActivityTaskResponse second = pollActivityTask();

        stub().completeActivityTask(CompleteActivityTaskRequest.newBuilder().setTaskToken(first.getTaskToken()).build());
        PollWorkflowTaskResponse inFlight = pollWorkflowTask();   // started; its history lacks the 2nd result

        stub().completeActivityTask(CompleteActivityTaskRequest.newBuilder().setTaskToken(second.getTaskToken()).build());
        assertThat(pendingWorkflowTasks(id)).as("no second workflow task while one is in flight").isZero();

        completeWorkflowTask(inFlight.getTaskToken());

        assertThat(pendingWorkflowTasks(id)).as("exactly one follow-up").isEqualTo(1);
        assertThat(eventTypes(id)).endsWith("ActivityTaskCompleted", "WorkflowTaskCompleted", "WorkflowTaskScheduled");
        assertThat(pollWorkflowTask().getHistoryList()).extracting(e -> e.getEventType())
                .filteredOn("ActivityTaskCompleted"::equals).hasSize(2);
    }

    @Test
    void invalidCommandsAreRejectedAndRecordedAsAWorkflowTaskFailure() {
        String id = startWorkflow();
        ByteString token = pollWorkflowTask().getTaskToken();

        assertThatThrownBy(() -> completeWorkflowTask(token,
                scheduleActivity(1, "a", null), scheduleActivity(1, "a", null)))   // same activitySeq twice
                .isInstanceOfSatisfying(StatusRuntimeException.class,
                        e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));

        assertThat(lastEvent(id, WorkflowTaskFailed.class).failure().type()).isEqualTo("InvalidCommand");
        assertThat(eventTypes(id)).doesNotContain("ActivityTaskScheduled"); // nothing from the bad batch persisted
    }

    @Test
    void malformedPayloadIsRejected() {
        startWorkflow();
        ByteString token = pollWorkflowTask().getTaskToken();

        assertThatThrownBy(() -> completeWorkflowTask(token, Command.newBuilder().setCompleteWorkflow(
                CompleteWorkflowCommand.newBuilder().setResult(payload("{not json"))).build()))
                .isInstanceOfSatisfying(StatusRuntimeException.class,
                        e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
    }

    @Test
    void garbageAndUnknownTokensAreRejected() {
        assertThatThrownBy(() -> completeWorkflowTask(ByteString.copyFromUtf8("garbage")))
                .isInstanceOfSatisfying(StatusRuntimeException.class,
                        e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));

        ByteString unknown = TaskToken.newBuilder().setTaskId(Long.MAX_VALUE)
                .setLeaseToken("00000000-0000-0000-0000-000000000000").build().toByteString();
        assertThatThrownBy(() -> completeWorkflowTask(unknown))
                .isInstanceOfSatisfying(StatusRuntimeException.class,
                        e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND));
    }

    @Test
    void missingTaskQueueIsRejected() {
        assertThatThrownBy(() -> stub().pollWorkflowTask(PollWorkflowTaskRequest.getDefaultInstance()))
                .isInstanceOfSatisfying(StatusRuntimeException.class,
                        e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
    }
}
