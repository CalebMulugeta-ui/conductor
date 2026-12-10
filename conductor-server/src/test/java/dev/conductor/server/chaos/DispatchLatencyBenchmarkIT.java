package dev.conductor.server.chaos;

import static org.assertj.core.api.Assumptions.assumeThat;
import static org.awaitility.Awaitility.await;

import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.WorkflowExecutionStarted;
import dev.conductor.core.history.WorkflowTaskStarted;
import dev.conductor.server.PostgresTestcontainer;
import dev.conductor.testkit.TestWorker;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Measures dispatch latency (workflow started → its first workflow task leased, both database timestamps)
 * across two engine nodes, with and without LISTEN/NOTIFY, at the production default re-check interval.
 * The numbers go to {@code docs/benchmarks.md}.
 *
 * <p>Opt-in ({@code -Dbench=true}): it is a measurement, not a correctness check, and takes about a minute.
 * Workflows run one at a time, so this measures the wake-up path, not throughput under load (M9).
 */
class DispatchLatencyBenchmarkIT {

    private static final Logger log = LoggerFactory.getLogger(DispatchLatencyBenchmarkIT.class);
    private static final int WARMUP = 20;
    private static final int SAMPLES = 100;
    private static final Path RESULTS = Path.of("target", "benchmarks", "dispatch-latency.csv");

    private final WorkflowDb db = new WorkflowDb(PostgresTestcontainer.startedInstance());

    @Test
    void crossNodeDispatchLatencyWithAndWithoutListenNotify() {
        assumeThat(Boolean.getBoolean("bench")).as("opt-in benchmark: run with -Dbench=true").isTrue();
        measure(false);
        measure(true);
    }

    private void measure(boolean listenNotify) {
        Map<String, String> settings = new HashMap<>(ChaosSettings.ENGINE);
        settings.put("conductor.poll.recheck-interval", "1s"); // production defaults
        settings.put("conductor.poll.long-poll-timeout", "30s");
        settings.put("conductor.poll.listen-notify", String.valueOf(listenNotify));
        String queue = "bench-" + UUID.randomUUID();
        try (EngineProcess nodeA = new EngineProcess(PostgresTestcontainer.startedInstance(), settings);
             EngineProcess nodeB = new EngineProcess(PostgresTestcontainer.startedInstance(), settings)) {
            try (var boot = Executors.newVirtualThreadPerTaskExecutor()) {
                List.of(nodeA, nodeB).stream().map(n -> CompletableFuture.supplyAsync(n::start, boot)).toList()
                        .forEach(CompletableFuture::join);
            }
            try (TestWorker worker = new TestWorker("localhost", nodeB.grpcPort(), queue, Duration.ofSeconds(60))
                    .registerWorkflow("OneStep", (ctx, input) -> ctx.executeActivity("step", input))
                    .registerActivity("step", (ctx, input) -> input)
                    .start(2, 2)) {
                String notify = listenNotify ? "listen-notify" : "recheck-only";
                run(new EngineClient(nodeB), queue, WARMUP); // JIT, connection pools
                record("same-node (" + notify + ")", run(new EngineClient(nodeB), queue, SAMPLES));
                record("cross-node (" + notify + ")", run(new EngineClient(nodeA), queue, SAMPLES));
            }
        }
    }

    /** Starts workflows one at a time through {@code client}, each after the previous one was dispatched. */
    private List<Duration> run(EngineClient client, String queue, int count) {
        List<Duration> latencies = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            String id = "bench-" + i + "-" + UUID.randomUUID();
            client.startWorkflow(id, "OneStep", queue, String.valueOf(i));
            await().atMost(Duration.ofSeconds(10)).pollInterval(Duration.ofMillis(5))
                    .until(() -> timeOf(id, WorkflowTaskStarted.class) != null);
            latencies.add(Duration.between(timeOf(id, WorkflowExecutionStarted.class), timeOf(id, WorkflowTaskStarted.class)));
        }
        return latencies;
    }

    private Instant timeOf(String workflowId, Class<?> type) {
        return db.history(workflowId).stream().filter(e -> type.isInstance(e.event()))
                .map(RecordedEvent::recordedAt).findFirst().orElse(null);
    }

    private static void record(String scenario, List<Duration> latencies) {
        List<Long> micros = latencies.stream().map(d -> d.toNanos() / 1_000).sorted().toList();
        long p50 = percentile(micros, 50);
        long p90 = percentile(micros, 90);
        long p99 = percentile(micros, 99);
        long max = micros.getLast();
        double mean = micros.stream().mapToLong(Long::longValue).average().orElse(0);
        log.info("DISPATCH [{}] n={} p50={}ms p90={}ms p99={}ms max={}ms mean={}ms", scenario, micros.size(),
                ms(p50), ms(p90), ms(p99), ms(max), ms((long) mean));
        try {
            Files.createDirectories(RESULTS.getParent());
            if (Files.notExists(RESULTS)) {
                Files.writeString(RESULTS, "timestamp,scenario,n,p50_ms,p90_ms,p99_ms,max_ms,mean_ms\n");
            }
            Files.writeString(RESULTS, String.join(",", Instant.now().toString(), scenario, String.valueOf(micros.size()),
                    ms(p50), ms(p90), ms(p99), ms(max), ms((long) mean)) + "\n", StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Nearest-rank percentile of an ascending list. */
    private static long percentile(List<Long> ascending, int p) {
        int rank = (int) Math.ceil(p / 100.0 * ascending.size());
        return ascending.get(Math.max(0, rank - 1));
    }

    private static String ms(long micros) {
        return String.format(java.util.Locale.ROOT, "%.1f", micros / 1000.0);
    }
}
