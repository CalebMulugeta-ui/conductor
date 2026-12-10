package dev.conductor.server.outbox;

import java.time.OffsetDateTime;
import java.util.List;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** The {@code event_outbox} table: the backlog of committed events not yet acknowledged by Kafka. */
@Repository
public class OutboxRepository {

    /**
     * Advisory lock key for "this node is relaying". Arbitrary but fixed: it only has to be the same on every
     * node and unused by anything else in the database ("conduct" in ASCII).
     */
    public static final long RELAY_LOCK_KEY = 0x636f6e64756374L;

    private final JdbcClient jdbc;

    public OutboxRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Called by EventStore inside the transition that appends the event, never on its own. */
    @Transactional(propagation = Propagation.MANDATORY)
    public void insert(String workflowId, long seq) {
        jdbc.sql("INSERT INTO event_outbox (workflow_id, seq) VALUES (?, ?)")
                .param(workflowId)
                .param(seq)
                .update();
    }

    /**
     * Takes the cluster-wide relay lock for the current transaction, without waiting. Released automatically
     * at commit or rollback, including when the node holding it dies (its connection drops).
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean tryLockRelay() {
        return Boolean.TRUE.equals(jdbc.sql("SELECT pg_try_advisory_xact_lock(?)")
                .param(RELAY_LOCK_KEY)
                .query(Boolean.class)
                .single());
    }

    /** The oldest unpublished events, in outbox id order. */
    public List<OutboxMessage> nextBatch(int limit) {
        return jdbc.sql("""
                        SELECT o.id, o.workflow_id, o.seq, e.event_type, e.attributes::text AS attributes, e.created_at
                        FROM event_outbox o
                        JOIN workflow_events e ON e.workflow_id = o.workflow_id AND e.seq = o.seq
                        ORDER BY o.id
                        LIMIT ?
                        """)
                .param(limit)
                .query((rs, n) -> new OutboxMessage(
                        rs.getLong("id"),
                        rs.getString("workflow_id"),
                        rs.getLong("seq"),
                        rs.getString("event_type"),
                        rs.getObject("created_at", OffsetDateTime.class).toInstant(),
                        rs.getString("attributes")))
                .list();
    }

    public void delete(List<OutboxMessage> published) {
        Long[] ids = published.stream().map(OutboxMessage::outboxId).toArray(Long[]::new);
        jdbc.sql("DELETE FROM event_outbox WHERE id = ANY(?)").param(ids).update();
    }
}
