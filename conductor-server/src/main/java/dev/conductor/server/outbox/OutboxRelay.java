package dev.conductor.server.outbox;

import dev.conductor.server.config.ConductorProperties;
import dev.conductor.server.scan.BackgroundScanner;
import java.util.List;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Publishes the outbox to Kafka (SPEC §4.4): at least once, in per-workflow order, from whichever engine
 * node gets there first.
 *
 * <p>One batch is one transaction:
 * <ol>
 *   <li>take the cluster-wide relay lock ({@code pg_try_advisory_xact_lock}); if another node holds it,
 *       do nothing this pass,
 *   <li>read the oldest rows in id order,
 *   <li>publish them and wait for the broker's acknowledgement,
 *   <li>delete them and commit.
 * </ol>
 * A crash or broker error anywhere before the commit leaves the rows in place for the next pass (on this
 * node or another): events can be published twice, never lost. Consumers dedupe on (workflowId, seq).
 *
 * <p><b>Why one relay at a time.</b> If two nodes published different batches concurrently, workflow X's
 * event 6 (in node B's batch) could reach Kafka before event 5 (in node A's). The advisory lock makes
 * relaying single-threaded across the cluster without leader election: the lock dies with its holder's
 * connection, so a crashed relay is replaced on the next pass of any other node.
 *
 * <p><b>Why id order is per-workflow seq order.</b> Transitions on one workflow are serialized by its row
 * lock, so the transaction appending event 6 can only insert its outbox row after event 5's transaction
 * has committed: within a workflow, ids grow with seq, and a later row is never visible before an earlier
 * one. Across workflows, rows may become visible out of id order (ids are assigned at insert, transactions
 * commit whenever they finish). That's why published rows are deleted rather than tracked with a "highest
 * id sent" cursor, which would skip a row that commits after a higher id was already published.
 *
 * <p>Holding a transaction open across the Kafka round trip is deliberate: it is what ties "deleted" to
 * "acknowledged". It holds no row locks other transitions need (only the advisory lock and, at the end,
 * the deleted outbox rows), and the producer's delivery timeout bounds how long it can last.
 */
public class OutboxRelay extends BackgroundScanner {

    /** Caps one pass, so a huge backlog can't keep the scanner thread from ever finishing a pass. */
    private static final int MAX_BATCHES_PER_PASS = 100;

    private final OutboxRepository outbox;
    private final EventPublisher publisher;
    private final TransactionTemplate tx;
    private final int batchSize;

    public OutboxRelay(OutboxRepository outbox, EventPublisher publisher, TransactionTemplate tx,
                       ConductorProperties properties) {
        super("outbox-relay", properties.outbox().interval());
        this.outbox = outbox;
        this.publisher = publisher;
        this.tx = tx;
        this.batchSize = properties.outbox().batchSize();
    }

    /** Publishes until the backlog is drained (or the pass cap is hit). Throws if a publish fails. */
    @Override
    public void runOnce() {
        for (int i = 0; i < MAX_BATCHES_PER_PASS; i++) {
            Integer published = tx.execute(s -> publishBatch());
            if (published == null || published < batchSize) {
                return;
            }
        }
    }

    private int publishBatch() {
        if (!outbox.tryLockRelay()) {
            return 0; // another node is relaying; it will drain the backlog
        }
        List<OutboxMessage> batch = outbox.nextBatch(batchSize);
        if (batch.isEmpty()) {
            return 0;
        }
        publisher.publish(batch); // throws -> rollback: rows stay for the next pass
        outbox.delete(batch);
        return batch.size();
    }
}
