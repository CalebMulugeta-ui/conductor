package dev.conductor.server.chaos;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Closed-loop load: keeps {@code concurrency} workflows in flight at all times. A new workflow is started
 * (over REST, rotating across engine nodes like a load balancer) as soon as one finishes. Closed-loop finds
 * the throughput the system sustains at that concurrency. The latency it measures is latency at that load;
 * it can't show queueing delay beyond saturation the way a fixed-rate (open-loop) generator would.
 *
 * <p>Completions are detected from the database ({@code closed_at}), the same clock the latency
 * measurement uses, so client-side polling never adds to a measured latency.
 */
final class LoadGenerator implements AutoCloseable {

    /** How often the completion tracker looks for newly closed workflows. Adds at most this much idle time. */
    private static final long TRACK_INTERVAL_MS = 20;

    private final EngineClient client;
    private final JdbcClient jdbc;
    private final String workflowType;
    private final String taskQueue;
    private final Semaphore permits;
    private final ExecutorService starts = Executors.newVirtualThreadPerTaskExecutor();
    private final Set<String> started = ConcurrentHashMap.newKeySet();
    private final Set<String> closed = ConcurrentHashMap.newKeySet();
    private final AtomicLong sequence = new AtomicLong();
    private volatile boolean running;
    private Thread starter;
    private Thread tracker;

    LoadGenerator(EngineClient client, JdbcClient jdbc, String workflowType, String taskQueue, int concurrency) {
        this.client = client;
        this.jdbc = jdbc;
        this.workflowType = workflowType;
        this.taskQueue = taskQueue;
        this.permits = new Semaphore(concurrency);
    }

    void start() {
        running = true;
        starter = Thread.ofVirtual().name("load-starter").start(this::startLoop);
        tracker = Thread.ofVirtual().name("load-tracker").start(this::trackLoop);
    }

    /** Stops starting new workflows. Those in flight keep running; {@link #started()} is final afterwards. */
    void stop() {
        running = false;
        starter.interrupt();
        try {
            starter.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        starts.close(); // waits for start requests already sent
    }

    Set<String> started() {
        return started;
    }

    @Override
    public void close() {
        if (running) {
            stop();
        }
        tracker.interrupt();
    }

    private void startLoop() {
        try {
            while (running) {
                permits.acquire();
                String id = "wf-" + sequence.incrementAndGet();
                started.add(id);
                starts.submit(() -> client.startWorkflow(id, workflowType, taskQueue, "{\"n\":1}"));
            }
        } catch (InterruptedException stopped) {
            // stop() interrupts a starter blocked on a permit
        }
    }

    /** Releases one permit per workflow that closed since the last look. */
    private void trackLoop() {
        Instant cursor = Instant.EPOCH;
        try {
            while (!Thread.currentThread().isInterrupted()) {
                List<Closed> rows = jdbc.sql("""
                                SELECT workflow_id, closed_at FROM workflow_executions
                                WHERE task_queue = ? AND closed_at >= ? ORDER BY closed_at LIMIT 10000
                                """)
                        .param(taskQueue).param(OffsetDateTime.ofInstant(cursor, ZoneOffset.UTC))
                        .query((rs, n) -> new Closed(rs.getString(1), rs.getObject(2, OffsetDateTime.class).toInstant()))
                        .list();
                for (Closed row : rows) {
                    if (closed.add(row.workflowId())) {
                        permits.release();
                    }
                    cursor = row.closedAt(); // >= on the next query: rows sharing this timestamp are deduplicated
                }
                Thread.sleep(TRACK_INTERVAL_MS);
            }
        } catch (InterruptedException stopped) {
            // close()
        } catch (RuntimeException e) {
            if (!Thread.currentThread().isInterrupted()) {
                throw e;
            }
        }
    }

    private record Closed(String workflowId, Instant closedAt) {
    }
}
