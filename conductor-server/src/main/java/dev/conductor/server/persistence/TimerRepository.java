package dev.conductor.server.persistence;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * The {@code timers} table: an index of pending timers so the firer doesn't have to replay histories to
 * find due ones. Rows change only inside workflow transitions (see {@link EventStore}), except
 * {@link #retireIfPending}, which tidies up a row whose timer history says is no longer open.
 */
@Repository
public class TimerRepository {

    private final JdbcClient jdbc;

    public TimerRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public record DueTimer(String workflowId, long timerSeq) {
    }

    void insert(String workflowId, long timerSeq, long startedEventSeq, Instant fireAt) {
        jdbc.sql("""
                        INSERT INTO timers (workflow_id, timer_seq, started_event_seq, fire_at, status)
                        VALUES (:workflowId, :timerSeq, :startedSeq, :fireAt, 'PENDING')
                        """)
                .param("workflowId", workflowId)
                .param("timerSeq", timerSeq)
                .param("startedSeq", startedEventSeq)
                .param("fireAt", fireAt.atOffset(ZoneOffset.UTC))
                .update();
    }

    void markFired(String workflowId, long timerSeq) {
        setStatus(workflowId, timerSeq, "FIRED");
    }

    void markCanceled(String workflowId, long timerSeq) {
        setStatus(workflowId, timerSeq, "CANCELED");
    }

    /** The workflow closed: its pending timers can never fire, so take them out of the scan. */
    void cancelAllPending(String workflowId) {
        jdbc.sql("UPDATE timers SET status = 'CANCELED' WHERE workflow_id = ? AND status = 'PENDING'")
                .param(workflowId)
                .update();
    }

    /**
     * Due timers, oldest first. Read without locks: several engine nodes may return the same timer, and
     * that's fine, because firing re-checks under the workflow lock and is a no-op the second time.
     * (Locking the timer row here would invert the lock order: workflow row first, always.)
     */
    public List<DueTimer> findDue(int limit) {
        return jdbc.sql("""
                        SELECT workflow_id, timer_seq FROM timers
                        WHERE status = 'PENDING' AND fire_at <= now()
                        ORDER BY fire_at
                        LIMIT ?
                        """)
                .param(limit)
                .query((rs, n) -> new DueTimer(rs.getString("workflow_id"), rs.getLong("timer_seq")))
                .list();
    }

    /**
     * A row is still PENDING but history says the timer is no longer open. Only possible if a row update
     * was missed; without this the firer would rescan the row forever.
     */
    public void retireIfPending(String workflowId, long timerSeq) {
        jdbc.sql("UPDATE timers SET status = 'CANCELED' WHERE workflow_id = ? AND timer_seq = ? AND status = 'PENDING'")
                .param(workflowId)
                .param(timerSeq)
                .update();
    }

    private void setStatus(String workflowId, long timerSeq, String status) {
        jdbc.sql("UPDATE timers SET status = :status WHERE workflow_id = :workflowId AND timer_seq = :timerSeq")
                .param("status", status)
                .param("workflowId", workflowId)
                .param("timerSeq", timerSeq)
                .update();
    }
}
