package dev.conductor.server.chaos;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.awaitility.Awaitility.await;

import dev.conductor.proto.v1.ActivityOptions;
import dev.conductor.server.PostgresTestcontainer;
import dev.conductor.testkit.TestWorker;
import dev.conductor.testkit.WorkflowFunction;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * The M9 load test (SPEC §11): throughput and start-to-complete latency of a 3-activity workflow, and
 * recovery after an engine node is SIGKILLed under load, at 1 and 3 engine nodes. Results go to
 * {@code target/benchmarks/} and from there into {@code docs/benchmarks.md}.
 *
 * <p>Opt-in ({@code -Dbench=true}): a measurement, not a correctness check, and it takes several minutes.
 * {@code -Dbench.only=<text>} runs only the scenarios whose name contains the text. It still asserts the
 * correctness invariants (every started workflow completes, none fails), because numbers from a system
 * that loses work are meaningless.
 *
 * <p>Each scenario gets fresh engine JVMs and a fresh database, so earlier runs' rows don't slow later ones.
 * Engines use the shipped defaults (10 s workflow-task timeout, 1 s reaper and re-check intervals) except
 * where a scenario says otherwise, and full JIT compilation (crash tests use a fast-start JVM).
 */
class LoadBenchmarkIT {

    private static final Logger log = LoggerFactory.getLogger(LoadBenchmarkIT.class);

    /** Workflows kept in flight by the closed-loop generator. */
    private static final int CONCURRENCY = Integer.getInteger("bench.concurrency", 60);
    /** Worker capacity, split evenly across one worker per node, so 1 and 3 nodes get the same total. */
    private static final int WORKFLOW_POLLERS = Integer.getInteger("bench.pollers", 30);
    private static final int ACTIVITY_POLLERS = Integer.getInteger("bench.pollers", 30);
    private static final Duration WARMUP = Duration.ofSeconds(Long.getLong("bench.warmup", 15));
    private static final Duration MEASURE = Duration.ofSeconds(Long.getLong("bench.measure", 30));
    private static final Duration AFTER_KILL = Duration.ofSeconds(40);
    private static final List<String> JVM = List.of("-Xmx1g");
    private static final Path RESULTS = Path.of("target", "benchmarks", "load.csv");
    private static final Path TIMELINE = Path.of("target", "benchmarks", "recovery-timeline.csv");

    private static final PostgreSQLContainer<?> POSTGRES = PostgresTestcontainer.startedInstance();

    /**
     * @param timeout the workflow-task timeout and every activity's start-to-close timeout: how long a lease
     *                held through a dead node takes to expire
     * @param kill    SIGKILL a node after the measurement window (1 node: restart it; 3 nodes: leave it dead)
     * @param engine  extra engine settings for this scenario
     */
    record Scenario(String name, int nodes, boolean listenNotify, Duration timeout, boolean kill,
                    Map<String, String> engine) {
        Scenario(String name, int nodes, boolean listenNotify, Duration timeout, boolean kill) {
            this(name, nodes, listenNotify, timeout, kill, Map.of());
        }
    }

    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(10);

    private static final List<Scenario> SCENARIOS = List.of(
            new Scenario("throughput-1-node", 1, true, DEFAULT_TIMEOUT, false),
            new Scenario("throughput-3-nodes", 3, true, DEFAULT_TIMEOUT, false),
            new Scenario("throughput-3-nodes-no-notify", 3, false, DEFAULT_TIMEOUT, false),
            // The diagnosis found the 10-connection pool to be the limit; how much does a bigger one buy?
            new Scenario("throughput-1-node-pool-30", 1, true, DEFAULT_TIMEOUT, false,
                    Map.of("spring.datasource.hikari.maximum-pool-size", "30")),
            new Scenario("recovery-1-node", 1, true, DEFAULT_TIMEOUT, true),
            new Scenario("recovery-3-nodes", 3, true, DEFAULT_TIMEOUT, true),
            new Scenario("recovery-3-nodes-2s-timeouts", 3, true, Duration.ofSeconds(2), true));

    @Test
    void throughputLatencyAndRecoveryAtOneAndThreeNodes() {
        assumeThat(Boolean.getBoolean("bench")).as("opt-in benchmark: run with -Dbench=true").isTrue();
        String only = System.getProperty("bench.only", "");
        SCENARIOS.stream().filter(s -> s.name().contains(only)).forEach(this::run);
    }

    private void run(Scenario s) {
        log.info("=== {} ===", s.name());
        String url = PostgresTestcontainer.jdbcUrlForDatabase(
                "bench_" + s.name().replace('-', '_') + "_" + System.currentTimeMillis());
        WorkflowDb db = new WorkflowDb(POSTGRES, url);
        Map<String, String> settings = new HashMap<>();
        settings.put("conductor.workflow-task.timeout", s.timeout().toMillis() + "ms");
        settings.put("conductor.poll.listen-notify", String.valueOf(s.listenNotify()));
        settings.putAll(s.engine());
        // Experiments: -Dbench.engine="key=value,key=value" adds or overrides engine settings for every scenario.
        for (String kv : System.getProperty("bench.engine", "").split(",")) {
            if (kv.contains("=")) {
                settings.put(kv.substring(0, kv.indexOf('=')).trim(), kv.substring(kv.indexOf('=') + 1).trim());
            }
        }
        log.info("engine settings: {}", settings);
        List<EngineProcess> nodes = IntStream.range(0, s.nodes())
                .mapToObj(i -> new EngineProcess(POSTGRES, url, settings, JVM)).toList();
        WorkflowFunction flow = threeActivities(ChaosSettings.activity(s.timeout()));
        List<TestWorker> workers = new ArrayList<>();
        try {
            startAll(nodes);
            for (EngineProcess node : nodes) {
                workers.add(worker(node, flow, s.nodes()));
            }
            try (LoadGenerator load = new LoadGenerator(new EngineClient(nodes.toArray(EngineProcess[]::new)),
                    db.jdbc(), "Load", "load", CONCURRENCY)) {
                load.start();
                hold(WARMUP, "warm-up: JIT compilation, connection pools, steady state");
                Instant measureStart = now(db);
                hold(MEASURE, "measurement window");
                Instant measureEnd = now(db);
                Stats steady = stats(db.jdbc(), measureStart, measureEnd);
                log.info("{}: {}", s.name(), steady);
                logBreakdown(db.jdbc(), measureStart, measureEnd);
                nodes.forEach(LoadBenchmarkIT::logEngineMetrics);

                Recovery recovery = null;
                if (s.kill()) {
                    recovery = killAndRecover(s, db, nodes, workers, flow, load, steady);
                } else {
                    load.stop();
                }
                awaitAllClosed(db, load);
                record(s, steady, recovery);
            }
        } finally {
            workers.forEach(TestWorker::close);
            nodes.forEach(EngineProcess::close);
        }
    }

    /**
     * Kills a node under load. One node: restarted at once (as Kubernetes would restart the pod). Three nodes:
     * left dead, and its worker reconnects to a survivor (as it would through a Service). Recovery time is
     * from the kill until the last workflow that was in flight at that moment has completed.
     */
    private Recovery killAndRecover(Scenario s, WorkflowDb db, List<EngineProcess> nodes, List<TestWorker> workers,
                                    WorkflowFunction flow, LoadGenerator load, Stats steady) {
        int victim = s.nodes() == 1 ? 0 : 1;
        Instant killedAt = now(db);
        nodes.get(victim).kill();
        Duration restart = Duration.ZERO;
        if (s.nodes() == 1) {
            restart = nodes.get(victim).start(); // same ports: the worker's channel reconnects by itself
        } else {
            workers.get(victim).close();
            workers.add(worker(nodes.get((victim + 1) % s.nodes()), flow, s.nodes()));
        }
        hold(AFTER_KILL, "load continues after the kill");
        load.stop();
        awaitAllClosed(db, load);

        JdbcClient jdbc = db.jdbc();
        OffsetDateTime kill = OffsetDateTime.ofInstant(killedAt, ZoneOffset.UTC);
        // In flight at the kill: started before it, closed after it.
        long inFlight = jdbc.sql("SELECT count(*) FROM workflow_executions WHERE created_at <= ? AND closed_at > ?")
                .param(kill).param(kill).query(Long.class).single();
        double drain = jdbc.sql("""
                        SELECT EXTRACT(EPOCH FROM max(closed_at) - ?::timestamptz) FROM workflow_executions
                        WHERE created_at <= ? AND closed_at > ?
                        """)
                .param(kill).param(kill).param(kill).query(Double.class).single();
        double firstCompletion = jdbc.sql("""
                        SELECT EXTRACT(EPOCH FROM min(closed_at) - ?::timestamptz) FROM workflow_executions
                        WHERE closed_at > ?
                        """)
                .param(kill).param(kill).query(Double.class).single();
        // Completions per second, from 10 s before the kill to the end of the run.
        List<int[]> timeline = jdbc.sql("""
                        SELECT floor(EXTRACT(EPOCH FROM closed_at - ?::timestamptz))::int AS second, count(*)::int
                        FROM workflow_executions WHERE closed_at >= ?::timestamptz - interval '10 seconds'
                        GROUP BY second ORDER BY second
                        """)
                .param(kill).param(kill).query((rs, n) -> new int[] {rs.getInt(1), rs.getInt(2)}).list();
        Recovery recovery = new Recovery(inFlight, drain, firstCompletion, restart.toMillis() / 1000.0, timeline);
        log.info("{}: {}", s.name(), recovery);
        return recovery;
    }

    private static WorkflowFunction threeActivities(ActivityOptions options) {
        return (ctx, input) -> {
            String a = ctx.executeActivity("step1", input, options);
            String b = ctx.executeActivity("step2", a, options);
            return ctx.executeActivity("step3", b, options);
        };
    }

    private static TestWorker worker(EngineProcess node, WorkflowFunction flow, int nodes) {
        return new TestWorker("localhost", node.grpcPort(), "load", Duration.ofSeconds(60))
                .registerWorkflow("Load", flow)
                .registerActivity("step1", (ctx, input) -> input)
                .registerActivity("step2", (ctx, input) -> input)
                .registerActivity("step3", (ctx, input) -> input)
                .start(WORKFLOW_POLLERS / nodes, ACTIVITY_POLLERS / nodes);
    }

    private static void startAll(List<EngineProcess> nodes) {
        try (var boot = Executors.newVirtualThreadPerTaskExecutor()) {
            nodes.stream().map(n -> CompletableFuture.supplyAsync(n::start, boot)).toList()
                    .forEach(CompletableFuture::join);
        }
    }

    /** Every started workflow must complete; none may fail. Waits for the stragglers after load stops. */
    private static void awaitAllClosed(WorkflowDb db, LoadGenerator load) {
        await().atMost(Duration.ofMinutes(3)).pollInterval(Duration.ofMillis(500))
                .until(() -> db.countWithStatus(load.started(), "RUNNING") == 0
                        && db.statuses(load.started()).size() == load.started().size());
        assertThat(db.countWithStatus(load.started(), "COMPLETED"))
                .as("every started workflow completed").isEqualTo(load.started().size());
    }

    /**
     * Lets the load run for a fixed time. A deliberate pause that sets up the measurement (CLAUDE.md allows a
     * commented sleep for this), not a wait for a condition.
     */
    private static void hold(Duration duration, String why) {
        log.info("{} ({} s)", why, duration.toSeconds());
        try {
            Thread.sleep(duration);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    /**
     * Where a workflow's time goes: the mean gap between consecutive history events, by event pair, for
     * workflows completed in the window. Scheduled -> Started is queue wait; Started -> Completed is the
     * worker round trip; an activity's Scheduled -> Completed includes both (no event marks its lease).
     */
    private static void logBreakdown(JdbcClient jdbc, Instant from, Instant to) {
        jdbc.sql("""
                        WITH done AS (
                            SELECT workflow_id FROM workflow_executions
                            WHERE status = 'COMPLETED' AND closed_at >= ? AND closed_at < ?),
                        gaps AS (
                            SELECT lag(e.event_type) OVER w AS prev, e.event_type AS next,
                                   EXTRACT(EPOCH FROM e.created_at - lag(e.created_at) OVER w) * 1000 AS ms
                            FROM workflow_events e JOIN done USING (workflow_id)
                            WINDOW w AS (PARTITION BY e.workflow_id ORDER BY e.seq))
                        SELECT prev || ' -> ' || next, count(*), round(avg(ms)::numeric, 1)
                        FROM gaps WHERE prev IS NOT NULL GROUP BY 1 ORDER BY 3 DESC
                        """)
                .param(OffsetDateTime.ofInstant(from, ZoneOffset.UTC)).param(OffsetDateTime.ofInstant(to, ZoneOffset.UTC))
                .query((rs, n) -> String.format(Locale.ROOT, "  %-55s n=%-6d mean %8.1f ms",
                        rs.getString(1), rs.getLong(2), rs.getDouble(3)))
                .list().forEach(log::info);
    }

    /** The engine's own view (M7 metrics): transition time, DB pool wait, schedule-to-start. */
    private static void logEngineMetrics(EngineProcess node) {
        try {
            String body = java.net.http.HttpClient.newHttpClient().send(
                    java.net.http.HttpRequest.newBuilder(node.actuator("/prometheus")).build(),
                    java.net.http.HttpResponse.BodyHandlers.ofString()).body();
            body.lines()
                    .filter(l -> l.startsWith("conductor_transition_seconds_count")
                            || l.startsWith("conductor_transition_seconds_sum")
                            || l.startsWith("conductor_tasks_schedule_to_start_seconds_count")
                            || l.startsWith("conductor_tasks_schedule_to_start_seconds_sum")
                            || l.startsWith("hikaricp_connections_acquire_seconds")
                            || l.startsWith("hikaricp_connections_pending")
                            || l.startsWith("hikaricp_connections_max")
                            || l.startsWith("process_cpu_usage")
                            || l.startsWith("system_cpu_usage")
                            || l.startsWith("jvm_threads_live"))
                    .forEach(l -> log.info("  metric {}", l));
        } catch (IOException e) {
            log.warn("could not scrape metrics", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static Instant now(WorkflowDb db) {
        return db.jdbc().sql("SELECT clock_timestamp()")
                .query((rs, n) -> rs.getObject(1, OffsetDateTime.class).toInstant()).single();
    }

    /** Throughput and latency of workflows that completed inside [from, to], all in database time. */
    private static Stats stats(JdbcClient jdbc, Instant from, Instant to) {
        List<Double> latencies = jdbc.sql("""
                        SELECT EXTRACT(EPOCH FROM closed_at - created_at) * 1000 FROM workflow_executions
                        WHERE status = 'COMPLETED' AND closed_at >= ? AND closed_at < ? ORDER BY 1
                        """)
                .param(OffsetDateTime.ofInstant(from, ZoneOffset.UTC)).param(OffsetDateTime.ofInstant(to, ZoneOffset.UTC))
                .query(Double.class).list();
        double window = Duration.between(from, to).toNanos() / 1e9;
        return new Stats(latencies.size(), window, latencies.size() / window,
                percentile(latencies, 50), percentile(latencies, 90), percentile(latencies, 99),
                latencies.isEmpty() ? 0 : latencies.getLast());
    }

    /** Nearest-rank percentile of a sorted list. */
    private static double percentile(List<Double> sorted, double p) {
        if (sorted.isEmpty()) {
            return 0;
        }
        int rank = (int) Math.ceil(p / 100 * sorted.size());
        return sorted.get(Math.max(0, rank - 1));
    }

    record Stats(int completed, double windowSeconds, double perSecond, double p50, double p90, double p99,
                 double max) {
    }

    record Recovery(long inFlightAtKill, double drainSeconds, double firstCompletionSeconds, double restartSeconds,
                    List<int[]> timeline) {
        @Override
        public String toString() {
            return String.format(Locale.ROOT, "in flight at kill %d, drained after %.2f s, first completion after "
                    + "%.2f s, restart %.2f s", inFlightAtKill, drainSeconds, firstCompletionSeconds, restartSeconds);
        }
    }

    private static void record(Scenario s, Stats st, Recovery r) {
        String row = String.format(Locale.ROOT, "%s,%s,%d,%s,%d,%d,%.1f,%.1f,%.1f,%.1f,%.1f,%.1f,%s,%s,%s,%s",
                Instant.now(), s.name(), s.nodes(), s.listenNotify(), s.timeout().toSeconds(), st.completed(),
                st.windowSeconds(), st.perSecond(), st.p50(), st.p90(), st.p99(), st.max(),
                r == null ? "" : r.inFlightAtKill(),
                r == null ? "" : String.format(Locale.ROOT, "%.2f", r.drainSeconds()),
                r == null ? "" : String.format(Locale.ROOT, "%.2f", r.firstCompletionSeconds()),
                r == null ? "" : String.format(Locale.ROOT, "%.2f", r.restartSeconds()));
        append(RESULTS, "timestamp,scenario,nodes,listen_notify,timeout_s,completed,window_s,workflows_per_s,"
                + "p50_ms,p90_ms,p99_ms,max_ms,in_flight_at_kill,drain_s,first_completion_s,restart_s", row);
        if (r != null) {
            for (int[] point : r.timeline()) {
                append(TIMELINE, "scenario,second_after_kill,completions", s.name() + "," + point[0] + "," + point[1]);
            }
        }
    }

    private static void append(Path file, String header, String row) {
        try {
            Files.createDirectories(file.getParent());
            if (!Files.exists(file)) {
                Files.writeString(file, header + System.lineSeparator());
            }
            Files.writeString(file, row + System.lineSeparator(), StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
