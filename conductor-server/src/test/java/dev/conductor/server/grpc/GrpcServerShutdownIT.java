package dev.conductor.server.grpc;

import static org.assertj.core.api.Assertions.assertThat;

import dev.conductor.proto.v1.PollActivityTaskRequest;
import dev.conductor.proto.v1.PollActivityTaskResponse;
import dev.conductor.proto.v1.WorkerServiceGrpc;
import dev.conductor.server.ConductorServerApplication;
import dev.conductor.server.PostgresTestcontainer;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Builds its own application context (instead of Spring's shared test context) because it shuts it down.
 * Rolling deploys stop engine nodes all the time; a node must not hang for a full long-poll timeout (30s)
 * waiting for idle polls to finish.
 */
class GrpcServerShutdownIT {

    @Test
    void shuttingDownReleasesWaitingLongPollsPromptly() throws Exception {
        PostgreSQLContainer<?> db = PostgresTestcontainer.startedInstance();
        // Command-line arguments, not builder.properties(): those are Spring's *default* properties, the lowest
        // precedence, so application.yml's datasource (localhost:5433, the compose Postgres) silently won.
        ConfigurableApplicationContext app = new SpringApplicationBuilder(ConductorServerApplication.class)
                .web(WebApplicationType.NONE)
                .run(
                        "--spring.datasource.url=" + db.getJdbcUrl(),
                        "--spring.datasource.username=" + db.getUsername(),
                        "--spring.datasource.password=" + db.getPassword(),
                        "--conductor.grpc.port=0",
                        "--conductor.poll.long-poll-timeout=30s");
        int port = app.getBean(GrpcServer.class).port();
        ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", port).usePlaintext().build();
        try {
            CompletableFuture<PollActivityTaskResponse> poll = CompletableFuture.supplyAsync(
                    () -> WorkerServiceGrpc.newBlockingStub(channel).withDeadlineAfter(60, TimeUnit.SECONDS)
                            .pollActivityTask(PollActivityTaskRequest.newBuilder().setTaskQueue("idle-queue").build()),
                    Executors.newVirtualThreadPerTaskExecutor());
            // Deliberate pause: let the poll reach its 30s wait before shutting down.
            TimeUnit.MILLISECONDS.sleep(500);

            long start = System.nanoTime();
            app.close();
            PollActivityTaskResponse response = poll.get(10, TimeUnit.SECONDS);
            long elapsedMs = (System.nanoTime() - start) / 1_000_000;

            assertThat(response.getTaskToken()).as("released with an empty response, not an error").isEmpty();
            assertThat(elapsedMs).as("shutdown did not wait out the 30s long poll").isLessThan(5_000);
        } finally {
            channel.shutdownNow();
            app.close();
        }
    }
}
