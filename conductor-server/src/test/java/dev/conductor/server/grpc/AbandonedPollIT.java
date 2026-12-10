package dev.conductor.server.grpc;

import static org.assertj.core.api.Assertions.assertThat;

import dev.conductor.proto.v1.PollActivityTaskRequest;
import dev.conductor.proto.v1.PollActivityTaskResponse;
import dev.conductor.proto.v1.WorkerServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * A worker that dies (or gives up) while its long poll is waiting must not have tasks leased to it
 * afterwards. Otherwise the response goes nowhere and the task is stuck until its lease expires. Found by
 * the M3 crash tests: a crashed worker's second poller kept taking retries.
 */
class AbandonedPollIT extends WorkerProtocolSupport {

    @Test
    void aPollWhoseCallerHasGoneAwayDoesNotLeaseTasks() throws Exception {
        ManagedChannel doomed = ManagedChannelBuilder.forAddress("localhost", grpcServer.port()).usePlaintext().build();
        CompletableFuture<PollActivityTaskResponse> ghost = CompletableFuture.supplyAsync(
                () -> WorkerServiceGrpc.newBlockingStub(doomed).withDeadlineAfter(10, TimeUnit.SECONDS)
                        .pollActivityTask(PollActivityTaskRequest.newBuilder().setTaskQueue(queue).build()),
                Executors.newVirtualThreadPerTaskExecutor());
        // Deliberate pause: let the poll reach its server-side wait, then kill the client like a crash would.
        TimeUnit.MILLISECONDS.sleep(500);
        doomed.shutdownNow();
        assertThat(ghost).failsWithin(5, TimeUnit.SECONDS);

        String id = workflowWithOneActivity(null); // the commit wakes every waiting poll, the ghost included

        PollActivityTaskResponse task = pollActivityTask();
        assertThat(task.getWorkflowId()).isEqualTo(id);
        assertThat(task.getAttempt()).as("first lease went to a live worker").isEqualTo(1);
    }
}
