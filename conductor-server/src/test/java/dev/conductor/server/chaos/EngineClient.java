package dev.conductor.server.chaos;

import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Starts workflows over the public REST API of one or more {@link EngineProcess} nodes, surviving restarts.
 * With several nodes it acts like a load balancer: requests rotate across nodes, and a failed attempt moves
 * on to the next node, so a dead node only costs a retry.
 */
final class EngineClient {

    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build();

    private final List<EngineProcess> engines;
    private final AtomicInteger next = new AtomicInteger();

    EngineClient(EngineProcess... engines) {
        this.engines = List.of(engines);
    }

    /**
     * Retries until the engine accepts the start. Safe because start is idempotent on workflowId (SPEC
     * §5.1): if an earlier try committed and only the response was lost, the retry gets 200, not a copy.
     */
    void startWorkflow(String workflowId, String workflowType, String taskQueue, String inputJson) {
        String body = "{\"workflowId\":\"" + workflowId + "\",\"workflowType\":\"" + workflowType
                + "\",\"taskQueue\":\"" + taskQueue + "\",\"input\":" + inputJson + "}";
        await().atMost(Duration.ofSeconds(90)).pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(100)).until(() -> {
            try {
                HttpResponse<String> response = HTTP.send(HttpRequest.newBuilder(nextEngine().api("/workflows"))
                        .timeout(Duration.ofSeconds(5))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
                if (response.statusCode() == 200 || response.statusCode() == 201) {
                    return true;
                }
                if (response.statusCode() >= 500) {
                    return false; // e.g. the node is shutting down; try again
                }
                throw new IllegalStateException("start rejected: " + response.statusCode() + " " + response.body());
            } catch (IOException e) {
                return false; // engine down or restarting
            }
        });
    }

    private EngineProcess nextEngine() {
        return engines.get(Math.floorMod(next.getAndIncrement(), engines.size()));
    }
}
