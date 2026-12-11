package dev.conductor.server.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;

import dev.conductor.core.Payload;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.server.PostgresTestcontainer;
import dev.conductor.server.persistence.TaskRepository;
import dev.conductor.server.workflow.StartWorkflowRequest;
import dev.conductor.server.workflow.WorkflowService;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.bean.override.convention.TestBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The transactional outbox (SPEC §4.4): every committed event is published, at least once, in per-workflow
 * order, by one relay at a time. Kafka is replaced by a recording publisher so failures can be injected
 * exactly; {@code KafkaOutboxIT} covers the real broker.
 *
 * <p>The relay's own schedule is set to an hour, so the test drives every pass with {@link OutboxRelay#runOnce}.
 * A small batch size makes one pass span several batches.
 */
@SpringBootTest(properties = {
        "conductor.outbox.enabled=true",
        "conductor.outbox.interval=1h",
        "conductor.outbox.batch-size=7"})
@Import(PostgresTestcontainer.class)
class OutboxIT {

    private static final RecordingPublisher PUBLISHER = new RecordingPublisher();

    @TestBean
    EventPublisher publisher;

    static EventPublisher publisher() {
        return PUBLISHER;
    }

    @MockitoSpyBean
    TaskRepository tasks;

    @Autowired
    WorkflowService workflows;

    @Autowired
    OutboxRelay relay;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    DataSource dataSource;

    @Autowired
    TransactionTemplate tx;

    @BeforeEach
    void startFromAnEmptyOutbox() {
        // Every test in this JVM writes outbox rows (always on); none of them matter here.
        jdbc.sql("DELETE FROM event_outbox").update();
        PUBLISHER.published.clear();
        PUBLISHER.failAfter = -1;
    }

    @Test
    void everyCommittedEventIsPublishedInPerWorkflowOrder() {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            String id = start();
            for (int s = 0; s < 3; s++) {
                signal(id, "s" + s); // one transition each, interleaved with other workflows' transitions
            }
            ids.add(id);
        }

        relay.runOnce();

        for (String id : ids) {
            assertThat(publishedSeqs(id)).as("published events of " + id)
                    .containsExactly(historySeqs(id).toArray(Long[]::new));
            assertThat(published(id)).extracting(OutboxMessage::eventType)
                    .containsExactly(workflows.history(id).stream().map(e -> e.event().eventType()).toArray(String[]::new));
            assertThat(outboxRows(id)).as("published rows are deleted").isZero();
        }
    }

    @Test
    void aRolledBackTransitionLeavesNoOutboxRow() {
        doThrow(new RuntimeException("simulated crash"))
                .when(tasks).insertWorkflowTask(anyString(), anyString(), anyLong(), any(Instant.class), anyMap());
        String id = "wf-" + UUID.randomUUID();

        assertThatThrownBy(() -> workflows.start(new StartWorkflowRequest(id, "Outboxed", "q", null)))
                .hasMessageContaining("simulated crash");

        assertThat(outboxRows(id)).isZero();
    }

    /**
     * The broker acknowledged part of a batch, then failed. The whole batch stays in the outbox and goes out
     * again on the next pass: duplicates, never gaps. Consumers dedupe on (workflowId, seq).
     */
    @Test
    void aFailedPublishKeepsTheRowsAndTheNextPassResendsThem() {
        String id = start();
        signal(id, "a");
        PUBLISHER.failAfter = 2;

        assertThatThrownBy(relay::runOnce).hasMessageContaining("simulated broker failure");
        assertThat(outboxRows(id)).as("nothing deleted after a failed publish").isEqualTo(3);

        relay.runOnce();
        assertThat(outboxRows(id)).isZero();
        assertThat(publishedSeqs(id)).as("at-least-once: the acknowledged prefix is sent twice")
                .containsExactly(1L, 2L, 1L, 2L, 3L);
        assertThat(new LinkedHashSet<>(publishedSeqs(id))).as("after dedupe: complete and in order")
                .containsExactly(1L, 2L, 3L);
    }

    /**
     * Two relays publishing different batches at once could reorder one workflow's events. So a relay pass
     * first takes a cluster-wide advisory lock and does nothing if another node holds it.
     */
    @Test
    void aRelayDoesNothingWhileAnotherNodeIsRelaying() throws Exception {
        String id = start();
        try (Connection otherNode = dataSource.getConnection()) {
            otherNode.setAutoCommit(false);
            try (PreparedStatement lock = otherNode.prepareStatement("SELECT pg_advisory_xact_lock(?)")) {
                lock.setLong(1, OutboxRepository.RELAY_LOCK_KEY);
                lock.executeQuery().close();
            }

            relay.runOnce();
            assertThat(published(id)).isEmpty();
            assertThat(outboxRows(id)).isEqualTo(2);

            otherNode.rollback(); // releases the lock
        }
        relay.runOnce();
        assertThat(publishedSeqs(id)).containsExactly(1L, 2L);
    }

    /**
     * Outbox ids are assigned at insert time, but transactions commit in a different order. Here a
     * transaction takes outbox ids, then commits only after a later transaction's rows were already
     * published. A relay that tracked "highest id published so far" would skip the late rows forever.
     * Deleting published rows instead means the relay always publishes whatever is left, in any commit order.
     */
    @Test
    void rowsThatCommitAfterLaterRowsWerePublishedAreStillPublished() throws Exception {
        String slow = start();
        String fast = "wf-" + UUID.randomUUID();
        relay.runOnce();
        PUBLISHER.published.clear();

        CountDownLatch inserted = new CountDownLatch(1);
        CountDownLatch commit = new CountDownLatch(1);
        Thread slowTx = Thread.ofVirtual().start(() -> tx.executeWithoutResult(s -> {
            signal(slow, "late"); // takes the lower outbox id ...
            inserted.countDown();
            await(commit);        // ... but commits last
        }));
        await(inserted);
        workflows.start(new StartWorkflowRequest(fast, "Outboxed", "q", null)); // higher ids, committed first

        relay.runOnce();
        assertThat(publishedSeqs(fast)).containsExactly(1L, 2L);
        assertThat(published(slow)).as("not visible yet").isEmpty();

        commit.countDown();
        slowTx.join(TimeUnit.SECONDS.toMillis(10));
        relay.runOnce();
        assertThat(publishedSeqs(slow)).as("the late row is published, not skipped").containsExactly(3L);
    }

    // ---------- helpers ----------

    /** Records what was "sent to Kafka". {@code failAfter = n}: the next batch fails after n messages. */
    static final class RecordingPublisher implements EventPublisher {
        final List<OutboxMessage> published = new CopyOnWriteArrayList<>();
        volatile int failAfter = -1;

        @Override
        public void publish(List<OutboxMessage> batch) {
            int limit = failAfter;
            failAfter = -1;
            for (int i = 0; i < batch.size(); i++) {
                if (i == limit) {
                    throw new IllegalStateException("simulated broker failure");
                }
                published.add(batch.get(i));
            }
        }
    }

    private String start() {
        String id = "wf-" + UUID.randomUUID();
        workflows.start(new StartWorkflowRequest(id, "Outboxed", "q", null));
        return id;
    }

    private void signal(String id, String name) {
        workflows.signal(id, name, new Payload("{}"), null);
    }

    private List<OutboxMessage> published(String workflowId) {
        return PUBLISHER.published.stream().filter(m -> m.workflowId().equals(workflowId)).toList();
    }

    private List<Long> publishedSeqs(String workflowId) {
        return published(workflowId).stream().map(OutboxMessage::seq).toList();
    }

    private List<Long> historySeqs(String workflowId) {
        return workflows.history(workflowId).stream().map(RecordedEvent::seq).toList();
    }

    private int outboxRows(String workflowId) {
        return jdbc.sql("SELECT count(*) FROM event_outbox WHERE workflow_id = ?")
                .param(workflowId).query(Integer.class).single();
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("timed out");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
