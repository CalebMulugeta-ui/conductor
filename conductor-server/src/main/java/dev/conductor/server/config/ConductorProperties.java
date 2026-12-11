package dev.conductor.server.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** Engine settings under {@code conductor.*}. Tests shrink the timeouts to keep time-based tests fast. */
@ConfigurationProperties("conductor")
public record ConductorProperties(
        @DefaultValue Grpc grpc,
        @DefaultValue Poll poll,
        @DefaultValue WorkflowTask workflowTask,
        @DefaultValue Reaper reaper,
        @DefaultValue Timers timers,
        @DefaultValue Outbox outbox,
        @DefaultValue Metrics metrics) {

    /** @param port 0 = pick a free port (tests) */
    public record Grpc(@DefaultValue("9090") int port, @DefaultValue("10s") Duration shutdownGracePeriod) {
    }

    /**
     * @param longPollTimeout how long a poll waits for work before returning empty
     * @param recheckInterval how often a waiting poll re-checks the DB even without a wake-up signal
     *                        (catches retries becoming visible, and work from other nodes if a NOTIFY is missed)
     * @param listenNotify    wake polls on this node when another node commits new work, via Postgres
     *                        LISTEN/NOTIFY; without it, cross-node work waits for the next recheck
     */
    public record Poll(@DefaultValue("30s") Duration longPollTimeout,
                       @DefaultValue("1s") Duration recheckInterval,
                       @DefaultValue("true") boolean listenNotify) {
    }

    /** @param timeout how long a worker may hold a workflow task before it is presumed dead */
    public record WorkflowTask(@DefaultValue("10s") Duration timeout,
                               @DefaultValue("1s") Duration retryInitialInterval,
                               @DefaultValue("60s") Duration retryMaximumInterval) {
    }

    public record Reaper(@DefaultValue("1s") Duration interval, @DefaultValue("100") int batchSize) {
    }

    /**
     * @param interval how often the timer firer scans for due timers; this bounds firing precision
     *                 (a timer fires up to one interval late), which is fine at workflow time scales
     */
    public record Timers(@DefaultValue("1s") Duration interval, @DefaultValue("100") int batchSize) {
    }

    /**
     * The Kafka relay for the transactional outbox (SPEC §4.4). Transitions always write outbox rows; this
     * only decides whether this node runs a relay to publish them. Off by default so the engine runs without
     * a broker. If no node runs a relay, the backlog just grows (until one does, or forever).
     *
     * @param enabled          run the outbox relay on this node (needs Kafka)
     * @param interval         how often an idle relay checks for new rows (bounds publish latency)
     * @param batchSize        rows per Kafka round trip; a pass keeps going while batches come back full
     * @param bootstrapServers Kafka brokers
     */
    public record Outbox(@DefaultValue("false") boolean enabled,
                         @DefaultValue("200ms") Duration interval,
                         @DefaultValue("500") int batchSize,
                         @DefaultValue("conductor.workflow-events") String topic,
                         @DefaultValue("localhost:9094") String bootstrapServers) {
    }

    /**
     * @param sampleInterval how often this node samples queue depth, oldest-task age and the outbox backlog
     *                       from the database (one grouped query); shorter than Prometheus's scrape interval
     */
    public record Metrics(@DefaultValue("5s") Duration sampleInterval) {
    }
}
