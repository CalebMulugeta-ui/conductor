package dev.conductor.server.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import dev.conductor.core.history.TimerFired;
import dev.conductor.proto.v1.ActivityOptions;
import dev.conductor.server.timer.TimerFirer;
import dev.conductor.server.worker.LeaseReaper;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/**
 * Background scanners run on every engine node. Correctness never depended on them coordinating (each item
 * is re-checked under the workflow lock), but efficiency does: if a scan <em>waited</em> for a workflow
 * another node is already handling, N nodes would walk the same due-list in lockstep, each queueing behind
 * the others and replaying histories only to find nothing to do. Scans instead take the workflow lock with
 * SKIP LOCKED and step over a busy workflow; the next pass picks it up.
 *
 * <p>Each test holds a workflow's row lock from a separate connection (standing in for another node mid-way
 * through the same item) and checks that a scan pass returns promptly without touching that workflow.
 */
class ScannerSkipLockedIT extends WorkerProtocolSupport {

    @Autowired
    TimerFirer timerFirer;

    @Autowired
    LeaseReaper reaper;

    @Autowired
    DataSource dataSource;

    @Test
    void timerFirerStepsOverAWorkflowAnotherNodeHoldsInsteadOfWaitingForIt() throws Exception {
        String id = startWorkflow();
        // Lock well before the timer is due, so this context's own background firer can't fire it first.
        completeWorkflowTask(pollWorkflowTask().getTaskToken(), TimerIT.startTimer(1, 500));

        try (HeldLock held = holdWorkflowLock(id)) {
            await().until(() -> isDue("SELECT count(*) FROM timers WHERE workflow_id = ? AND fire_at <= now()", id));
            assertTimeoutPreemptively(Duration.ofSeconds(2), timerFirer::runOnce,
                    "a scan must not block on a workflow another node holds");
            assertThat(lastEvent(id, TimerFired.class)).isNull();
        }
        awaitEvent(id, TimerFired.class); // released: a later pass fires it
    }

    @Test
    void leaseReaperStepsOverAWorkflowAnotherNodeHoldsInsteadOfWaitingForIt() throws Exception {
        ActivityOptions shortLease = ActivityOptions.newBuilder()
                .setStartToCloseTimeout(millis(500)).setRetryPolicy(retry(10, 5)).build();
        String id = workflowWithOneActivity(shortLease);
        pollActivityTask(); // leased and abandoned; locked below before the lease can expire

        try (HeldLock held = holdWorkflowLock(id)) {
            await().until(() -> isDue(
                    "SELECT count(*) FROM tasks WHERE workflow_id = ? AND status = 'LEASED' AND lease_expires_at <= now()",
                    id));
            assertTimeoutPreemptively(Duration.ofSeconds(2), reaper::runOnce,
                    "a scan must not block on a workflow another node holds");
            assertThat(taskAttempt(id)).as("not retried while locked").isEqualTo(1);
        }
        await().atMost(Duration.ofSeconds(10)).until(() -> taskAttempt(id) == 2); // released: retried
    }

    private boolean isDue(String countSql, String workflowId) {
        return jdbc.sql(countSql).param(workflowId).query(Long.class).single() == 1;
    }

    private int taskAttempt(String workflowId) {
        return jdbc.sql("SELECT attempt FROM tasks WHERE workflow_id = ? AND kind = 'ACTIVITY'")
                .param(workflowId).query(Integer.class).single();
    }

    /** A transaction on its own connection holding the workflow row lock until closed (then rolled back). */
    private HeldLock holdWorkflowLock(String workflowId) throws SQLException {
        Connection connection = dataSource.getConnection();
        connection.setAutoCommit(false);
        try (PreparedStatement lock = connection.prepareStatement(
                "SELECT 1 FROM workflow_executions WHERE workflow_id = ? FOR UPDATE")) {
            lock.setString(1, workflowId);
            lock.executeQuery().close();
        }
        return new HeldLock(connection);
    }

    private record HeldLock(Connection connection) implements AutoCloseable {
        @Override
        public void close() throws SQLException {
            connection.rollback();
            connection.close();
        }
    }
}
