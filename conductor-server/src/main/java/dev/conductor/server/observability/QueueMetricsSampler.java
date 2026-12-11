package dev.conductor.server.observability;

import dev.conductor.server.config.ConductorProperties;
import dev.conductor.server.persistence.TaskRow.TaskKind;
import dev.conductor.server.scan.BackgroundScanner;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MultiGauge;
import io.micrometer.core.instrument.Tags;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/**
 * Samples the queue from the database: ready tasks per queue, how long the oldest one has waited, and the
 * outbox backlog.
 *
 * <p><b>Why sample, not count in memory:</b> the queue is shared by all engine nodes, and only the database
 * knows its true size. Counting enqueues and dequeues per node would drift (crashes, other nodes' work).
 * A periodic grouped query is exact, and its cost doesn't grow with the scrape rate or with the number of
 * Prometheus servers scraping.
 *
 * <p><b>Every node reports the same value.</b> These are cluster-wide facts, so with N nodes Prometheus
 * holds N identical series: aggregate them with {@code max}, never {@code sum}.
 *
 * <p><b>Oldest-task age is the scaling signal:</b> depth alone can't tell a big backlog that drains fast
 * from a small one nobody serves. Age says how stale the oldest ready work is. A queue with no ready tasks
 * has no series at all (it drops out instead of reporting 0).
 */
@Component
public class QueueMetricsSampler extends BackgroundScanner {

    private final JdbcClient jdbc;
    private final MultiGauge pending;
    private final MultiGauge oldestAge;
    private final AtomicLong outboxBacklog = new AtomicLong();

    public QueueMetricsSampler(JdbcClient jdbc, MeterRegistry registry, ConductorProperties properties) {
        super("queue-metrics-sampler", properties.metrics().sampleInterval());
        this.jdbc = jdbc;
        this.pending = MultiGauge.builder("conductor.tasks.pending")
                .description("Tasks ready to run (visible now) that no worker has leased yet")
                .register(registry);
        this.oldestAge = MultiGauge.builder("conductor.tasks.oldest.pending.age")
                .description("How long the oldest ready task has been waiting for a worker")
                .baseUnit("seconds")
                .register(registry);
        Gauge.builder("conductor.outbox.backlog", outboxBacklog, AtomicLong::get)
                .description("Events committed but not yet published to Kafka")
                .register(registry);
    }

    private record QueueSample(TaskKind kind, String taskQueue, long ready, double oldestAgeSeconds) {
    }

    @Override
    public void runOnce() {
        List<QueueSample> samples = jdbc.sql("""
                        SELECT kind, task_queue, count(*) AS ready,
                               EXTRACT(EPOCH FROM now() - min(visible_at)) AS oldest_age
                        FROM tasks
                        WHERE status = 'PENDING' AND visible_at <= now()
                        GROUP BY kind, task_queue
                        """)
                .query((rs, n) -> new QueueSample(TaskKind.valueOf(rs.getString("kind")), rs.getString("task_queue"),
                        rs.getLong("ready"), rs.getDouble("oldest_age")))
                .list();
        // overwrite = true: queues missing from this sample are removed, so a drained queue stops reporting.
        pending.register(samples.stream()
                .map(s -> MultiGauge.Row.of(tags(s), s.ready()))
                .toList(), true);
        oldestAge.register(samples.stream()
                .map(s -> MultiGauge.Row.of(tags(s), s.oldestAgeSeconds()))
                .toList(), true);
        outboxBacklog.set(jdbc.sql("SELECT count(*) FROM event_outbox").query(Long.class).single());
    }

    private static Tags tags(QueueSample s) {
        return Tags.of("kind", ConductorMetrics.label(s.kind()), "task_queue", s.taskQueue());
    }
}
