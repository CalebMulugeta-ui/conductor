package dev.conductor.server.chaos;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import dev.conductor.core.check.HistoryInvariants;
import dev.conductor.core.history.HistoryEvent;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.TimerFired;
import dev.conductor.core.history.WorkflowExecutionCompleted;
import dev.conductor.core.history.WorkflowTaskCompleted;
import dev.conductor.core.history.WorkflowTaskFailed;
import dev.conductor.core.history.WorkflowTaskStarted;
import dev.conductor.core.history.WorkflowTaskTimedOut;
import dev.conductor.proto.v1.ActivityOptions;
import dev.conductor.server.KafkaTestcontainer;
import dev.conductor.server.PostgresTestcontainer;
import dev.conductor.server.ReplayCheck;
import dev.conductor.testkit.TestWorker;
import dev.conductor.testkit.WorkflowFunction;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * M6: three engine nodes, each its own JVM, sharing one database. Nodes keep no state of their own; the
 * database is the only thing they coordinate through (SKIP LOCKED leases, the workflow row lock, fencing
 * tokens). Workers are spread across the nodes, so every node's pollers compete for the same rows, and every
 * node's lease reaper and timer firer scan the same tables.
 *
 * <p>Every node also runs the outbox relay to a real Kafka broker. Both tests end by reading the topic like
 * a downstream consumer and checking that every committed event arrived, in per-workflow order.
 */
class MultiNodeIT {

    private static final int NODES = 3;
    private static final int WORKERS_PER_NODE = 2;
    private static final int WORKFLOWS = 150;
    private static final int[] ACTIVITY_SEQS = {1, 3, 4};

    private final String queue = "multi-" + UUID.randomUUID();
    private final String topic = "workflow-events-" + UUID.randomUUID();
    private final List<EngineProcess> nodes = IntStream.range(0, NODES)
            .mapToObj(i -> new EngineProcess(PostgresTestcontainer.startedInstance(), engineSettings()))
            .toList();
    private final WorkflowDb db = new WorkflowDb(PostgresTestcontainer.startedInstance());
    private final List<TestWorker> workers = new CopyOnWriteArrayList<>();
    private final List<String> ids = new CopyOnWriteArrayList<>();

    /** Every activity execution, in the order they happened. */
    private final List<Execution> executions = new CopyOnWriteArrayList<>();
    /** The downstream system: first write per idempotency key wins. */
    private final Map<String, String> ledger = new ConcurrentHashMap<>();

    private record Execution(String key, int attempt, int node) {
    }

    @BeforeEach
    void createTopic() {
        KafkaTestcontainer.createTopic(topic, 3);
    }

    @AfterEach
    void tearDown() {
        workers.forEach(TestWorker::close);
        nodes.forEach(EngineProcess::close);
    }

    /**
     * Without crashes, at-least-once delivery collapses to exactly-once: the only way an activity could run
     * twice is if two nodes leased the same task. The long start-to-close timeout rules out the legitimate
     * cause of a second run (a lease expiring under load), so any duplicate here is a double dispatch.
     */
    @Test
    void noTaskIsDispatchedTwiceAcrossThreeNodes() {
        WorkflowFunction flow = flow(ChaosSettings.activity(Duration.ofSeconds(30)));
        startNodes();
        for (int node = 0; node < NODES; node++) {
            for (int w = 0; w < WORKERS_PER_NODE; w++) {
                workers.add(worker(node, flow, Hold.NONE));
            }
        }

        startWorkflows(new EngineClient(nodes.toArray(EngineProcess[]::new)));
        // Stop waiting at the first double dispatch, so a broken lease fails fast and says why.
        await().atMost(Duration.ofMinutes(3)).pollInterval(Duration.ofMillis(500))
                .until(() -> allCompleted() || runsPerKey().values().stream().anyMatch(runs -> runs > 1));

        assertThat(runsPerKey()).as("each activity task was leased exactly once").allSatisfy((key, runs) ->
                assertThat(runs).as(key).isEqualTo(1));
        assertThat(db.countWithStatus(ids, "COMPLETED")).isEqualTo(WORKFLOWS);
        assertThat(runsPerKey().keySet()).containsExactlyInAnyOrderElementsOf(expectedKeys());
        for (int node = 0; node < NODES; node++) {
            int n = node;
            assertThat(executions).as("node %d dispatched work", n).anyMatch(e -> e.node() == n);
        }
        for (String id : ids) {
            List<RecordedEvent> history = assertValidCompletedHistory(id, flow);
            assertThat(count(history, WorkflowTaskStarted.class))
                    .as("each workflow task of %s handed out once and completed once", id)
                    .isEqualTo(count(history, WorkflowTaskCompleted.class));
            assertThat(count(history, WorkflowTaskTimedOut.class) + count(history, WorkflowTaskFailed.class))
                    .as("no workflow task of %s lost or failed", id).isZero();
        }
        assertEveryEventWasPublishedInPerWorkflowOrder();
    }

    /**
     * Kill one node for good (SIGKILL / TerminateProcess) while it is in the middle of serving activity
     * tasks, and don't bring it back. Work in flight through the dead node is recovered by the survivors:
     * their lease reaper expires the orphaned leases and their workers run the retries. Nothing is lost.
     */
    @Test
    void killingANodeLosesNothing() {
        WorkflowFunction flow = flow(ChaosSettings.activity(Duration.ofSeconds(2)));
        int victim = 1;
        Hold hold = new Hold(victim);
        startNodes();
        for (int node = 0; node < NODES; node++) {
            for (int w = 0; w < WORKERS_PER_NODE; w++) {
                workers.add(worker(node, flow, hold));
            }
        }
        List<TestWorker> victimWorkers = List.copyOf(workers.subList(victim * WORKERS_PER_NODE,
                (victim + 1) * WORKERS_PER_NODE));

        EngineClient client = new EngineClient(nodes.toArray(EngineProcess[]::new));
        Thread starter = Thread.ofVirtual().start(() -> startWorkflows(client));

        // Once the run is well under way, freeze the victim's activities right after their side effect,
        // before they report: those tasks are now guaranteed to be in flight through the victim node.
        await().atMost(Duration.ofMinutes(1)).until(() -> db.countWithStatus(ids, "COMPLETED") >= WORKFLOWS / 3);
        hold.active = true;
        await().atMost(Duration.ofSeconds(10)).until(() -> !hold.held.isEmpty());
        nodes.get(victim).kill();
        Set<String> inFlightAtKill = Set.copyOf(hold.held);
        hold.release.countDown(); // their reports now go to a dead node

        // The load balancer stops routing to the dead node: its workers are replaced by workers on survivors.
        workers.removeAll(victimWorkers);
        victimWorkers.forEach(w -> Thread.ofVirtual().start(w::close));
        workers.add(worker(0, flow, Hold.NONE));
        workers.add(worker(2, flow, Hold.NONE));

        await().atMost(Duration.ofSeconds(60)).until(() -> !starter.isAlive());
        awaitAllCompleted();

        for (String id : ids) {
            assertValidCompletedHistory(id, flow);
        }
        assertThat(ledger.keySet()).as("every activity's side effect recorded exactly once downstream")
                .containsExactlyInAnyOrderElementsOf(expectedKeys());
        assertThat(inFlightAtKill).as("work in flight on the dead node was retried on a survivor")
                .allSatisfy(key -> assertThat(executions).anyMatch(e ->
                        e.key().equals(key) && e.node() != victim && e.attempt() >= 2));
        assertEveryEventWasPublishedInPerWorkflowOrder();
    }

    // ---------- helpers ----------

    private Map<String, String> engineSettings() {
        Map<String, String> settings = new HashMap<>(ChaosSettings.ENGINE);
        settings.put("conductor.outbox.enabled", "true");
        settings.put("conductor.outbox.bootstrap-servers", KafkaTestcontainer.bootstrapServers());
        settings.put("conductor.outbox.topic", topic);
        settings.put("conductor.outbox.interval", "100ms");
        return settings;
    }

    /**
     * Reads the topic as a consumer would and checks the outbox guarantee (SPEC §4.4): every committed event
     * is published, at least once; a workflow's events share one partition (keyed by workflow id); and after
     * deduplicating on (workflowId, seq), each workflow's events arrive in seq order. A node killed mid-publish
     * may cause duplicates, never gaps or reordering.
     */
    private void assertEveryEventWasPublishedInPerWorkflowOrder() {
        Map<String, List<RecordedEvent>> histories = new HashMap<>();
        ids.forEach(id -> histories.put(id, db.history(id)));
        long committed = histories.values().stream().mapToLong(List::size).sum();
        try (EventStream stream = new EventStream(KafkaTestcontainer.bootstrapServers(), topic)) {
            // The topic also carries events of other tests' workflows (the outbox backlog they left), so count
            // only ours.
            Set<String> ours = Set.copyOf(ids);
            List<EventStream.Received> received = stream.readUntil(all -> all.stream()
                    .filter(r -> ours.contains(r.workflowId()))
                    .map(r -> r.workflowId() + "#" + r.seq()).distinct().count() >= committed, Duration.ofSeconds(60));

            for (String id : ids) {
                List<EventStream.Received> mine = received.stream().filter(r -> r.workflowId().equals(id)).toList();
                List<String> firstArrivals = mine.stream().map(r -> r.seq() + ":" + r.eventType()).distinct().toList();
                assertThat(firstArrivals).as("every event of %s, deduplicated, in seq order (outbox backlog %d, %d records received)",
                                id, db.outboxBacklog(), received.size())
                        .containsExactlyElementsOf(histories.get(id).stream()
                                .map(e -> e.seq() + ":" + e.event().eventType()).toList());
                assertThat(mine.stream().map(EventStream.Received::partition).distinct()).as("one partition for " + id)
                        .hasSize(1);
                assertThat(mine).as("records of %s are keyed by its id", id).allMatch(r -> id.equals(r.key()));
            }
        }
    }

    /** Activities at seqs 1, 3, 4 and a durable timer at seq 2, so the timer firers on all nodes race too. */
    private static WorkflowFunction flow(ActivityOptions activity) {
        return (ctx, input) -> {
            String a = ctx.executeActivity("a", input, activity);
            ctx.sleep(Duration.ofMillis(200));
            String b = ctx.executeActivity("b", a, activity);
            return ctx.executeActivity("c", b, activity);
        };
    }

    /** Freezes one node's activities after their side effect, so the test controls what is in flight. */
    private static final class Hold {
        static final Hold NONE = new Hold(-1);
        final int node;
        final Set<String> held = ConcurrentHashMap.newKeySet();
        final CountDownLatch release = new CountDownLatch(1);
        volatile boolean active;

        Hold(int node) {
            this.node = node;
        }
    }

    private TestWorker worker(int node, WorkflowFunction flow, Hold hold) {
        TestWorker worker = new TestWorker("localhost", nodes.get(node).grpcPort(), queue)
                .registerWorkflow("Flow", flow);
        for (String type : List.of("a", "b", "c")) {
            worker.registerActivity(type, (ctx, input) -> {
                executions.add(new Execution(ctx.idempotencyKey(), ctx.attempt(), node));
                String output = "{\"" + type + "\":" + input + "}";
                ledger.putIfAbsent(ctx.idempotencyKey(), output);
                if (hold.active && hold.node == node) {
                    hold.held.add(ctx.idempotencyKey());
                    hold.release.await();
                }
                return output;
            });
        }
        return worker.start(2, 4);
    }

    private void startNodes() {
        // Start in parallel: each JVM takes a few seconds to boot. join() rethrows a failed boot.
        try (var boot = Executors.newVirtualThreadPerTaskExecutor()) {
            nodes.stream().map(n -> CompletableFuture.supplyAsync(n::start, boot))
                    .toList()
                    .forEach(CompletableFuture::join);
        }
    }

    private void startWorkflows(EngineClient client) {
        for (int i = 0; i < WORKFLOWS; i++) {
            String id = "multi-" + i + "-" + UUID.randomUUID();
            client.startWorkflow(id, "Flow", queue, String.valueOf(i));
            ids.add(id);
        }
    }

    private void awaitAllCompleted() {
        await().atMost(Duration.ofMinutes(3)).pollInterval(Duration.ofMillis(500)).until(this::allCompleted);
    }

    private boolean allCompleted() {
        return ids.size() == WORKFLOWS && db.countWithStatus(ids, "COMPLETED") == WORKFLOWS;
    }

    private Map<String, Long> runsPerKey() {
        Map<String, Long> runs = new HashMap<>();
        executions.forEach(e -> runs.merge(e.key(), 1L, Long::sum));
        return runs;
    }

    private List<String> expectedKeys() {
        List<String> keys = new ArrayList<>();
        for (String id : ids) {
            for (int seq : ACTIVITY_SEQS) {
                keys.add(id + "/" + seq);
            }
        }
        return keys;
    }

    private List<RecordedEvent> assertValidCompletedHistory(String id, WorkflowFunction flow) {
        List<RecordedEvent> history = db.history(id);
        assertThat(HistoryInvariants.violations(history)).as("invariants of " + id).isEmpty();
        for (int n = 0; n < history.size(); n++) {
            assertThat(history.get(n).seq()).as("contiguous seqs in " + id).isEqualTo(n + 1);
        }
        assertThat(count(history, WorkflowExecutionCompleted.class)).as("completions of " + id).isEqualTo(1);
        assertThat(count(history, TimerFired.class)).as("timer firings of " + id).isEqualTo(1);
        assertThat(ReplayCheck.mismatches(flow, id, history)).as("replay of " + id).isEmpty();
        String input = id.split("-")[1];
        assertThat(db.result(id)).as("result of " + id)
                .isEqualToIgnoringWhitespace("{\"c\":{\"b\":{\"a\":" + input + "}}}");
        assertThat(db.unfinishedTasks(List.of(id))).as("orphaned tasks of " + id).isZero();
        return history;
    }

    private static long count(List<RecordedEvent> history, Class<? extends HistoryEvent> type) {
        return history.stream().map(RecordedEvent::event).filter(type::isInstance).count();
    }
}
