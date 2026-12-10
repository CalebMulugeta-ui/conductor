package dev.conductor.server.timer;

import dev.conductor.core.decide.WorkflowDecisions;
import dev.conductor.server.config.ConductorProperties;
import dev.conductor.server.persistence.EventStore;
import dev.conductor.server.persistence.TimerRepository;
import dev.conductor.server.persistence.TimerRepository.DueTimer;
import dev.conductor.server.scan.BackgroundScanner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Fires due timers (SPEC §6.7): appends {@code TimerFired} and wakes the workflow. Nothing about a
 * pending timer lives in memory, so a 30-day sleep survives any number of engine restarts; a timer that
 * came due while every node was down fires on the first scan after one comes back.
 *
 * <p>Exactly-once firing is guaranteed by the transition, not by this scan: under the workflow lock,
 * {@link WorkflowDecisions#fireTimer} returns nothing for a timer that is no longer open, and the reducer
 * would reject a second {@code TimerFired} anyway.
 */
@Component
public class TimerFirer extends BackgroundScanner {

    private static final Logger log = LoggerFactory.getLogger(TimerFirer.class);

    private final TimerRepository timers;
    private final EventStore eventStore;
    private final TransactionTemplate tx;
    private final int batchSize;

    public TimerFirer(TimerRepository timers, EventStore eventStore, TransactionTemplate tx,
                      ConductorProperties properties) {
        super("timer-firer", properties.timers().interval());
        this.timers = timers;
        this.eventStore = eventStore;
        this.tx = tx;
        this.batchSize = properties.timers().batchSize();
    }

    @Override
    public void runOnce() {
        for (DueTimer due : timers.findDue(batchSize)) {
            try {
                fire(due);
            } catch (RuntimeException e) {
                log.warn("Failed to fire timer {} of {}", due.timerSeq(), due.workflowId(), e);
            }
        }
    }

    /**
     * Fires one timer in its own transaction, so a failure on one workflow can't block the others.
     * Idempotent: calling it again (or from another node) for the same timer records nothing. If the
     * workflow is locked (another node is firing this timer, or a worker is completing a task), it is
     * skipped rather than waited for; if still due, the next pass fires it.
     */
    public void fire(DueTimer due) {
        tx.executeWithoutResult(s -> eventStore.tryTransition(due.workflowId(),
                        state -> WorkflowDecisions.fireTimer(state, due.timerSeq()))
                .filter(result -> result.newEvents().isEmpty())
                .ifPresent(nothingToFire -> timers.retireIfPending(due.workflowId(), due.timerSeq())));
    }
}
