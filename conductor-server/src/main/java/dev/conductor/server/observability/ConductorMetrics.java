package dev.conductor.server.observability;

import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.WorkflowExecutionCompleted;
import dev.conductor.core.history.WorkflowExecutionFailed;
import dev.conductor.core.history.WorkflowExecutionStarted;
import dev.conductor.server.persistence.TaskRow;
import dev.conductor.server.persistence.TaskRow.TaskKind;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.function.Supplier;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * The engine's business metrics (SPEC §8). Infrastructure metrics (JVM, HTTP, the connection pool) come
 * from Spring Boot Actuator for free.
 *
 * <p><b>Counted after commit.</b> Every counter here describes a state change, so it is incremented only
 * once the transaction that made the change commits. A transition that rolls back (a stale lease, an
 * illegal command) changed nothing and counts nothing.
 *
 * <p><b>Labels are bounded.</b> Workflow type, activity type, task queue and kind come from code the
 * operator deploys, so their number is small. Workflow ids and task ids are never labels: each label
 * value is a separate time series in Prometheus, and per-id series would grow without bound. Ids
 * belong in logs and traces.
 *
 * <p><b>Timers are histograms.</b> They publish Prometheus buckets rather than client-side percentiles:
 * a p99 computed inside each node can't be combined across nodes, while buckets can be summed and the
 * quantile taken afterwards ({@code histogram_quantile} in PromQL).
 */
@Component
public class ConductorMetrics {

    public enum AttemptOutcome { COMPLETED, FAILED, TIMED_OUT }

    private final MeterRegistry registry;
    private final Timer transitions;

    public ConductorMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.transitions = Timer.builder("conductor.transition")
                .description("One workflow state transition: lock, replay history, decide, append")
                .publishPercentileHistogram()
                .maximumExpectedValue(Duration.ofSeconds(10))
                .register(registry);
    }

    /** Counts workflow starts and closes among events just appended (once their transaction commits). */
    public void eventsAppended(String workflowType, List<RecordedEvent> events) {
        for (RecordedEvent recorded : events) {
            switch (recorded.event()) {
                case WorkflowExecutionStarted e -> afterCommit(() -> Counter.builder("conductor.workflows.started")
                        .description("Workflows started")
                        .tag("workflow_type", e.workflowType())
                        .register(registry).increment());
                case WorkflowExecutionCompleted e -> afterCommit(() -> closed(workflowType, "completed"));
                case WorkflowExecutionFailed e -> afterCommit(() -> closed(workflowType, "failed"));
                default -> {
                    // Only lifecycle events are counted.
                }
            }
        }
    }

    private void closed(String workflowType, String outcome) {
        Counter.builder("conductor.workflows.closed")
                .description("Workflows that reached a final state")
                .tag("workflow_type", workflowType)
                .tag("outcome", outcome)
                .register(registry).increment();
    }

    /**
     * One activity attempt ended. Retries write no history event (SPEC §4.3), so attempts can't be derived
     * from the event log and are counted where each attempt ends.
     */
    public void activityAttempt(String activityType, AttemptOutcome outcome) {
        afterCommit(() -> Counter.builder("conductor.activity.attempts")
                .description("Activity attempts, by how they ended")
                .tag("activity_type", activityType)
                .tag("outcome", outcome.name().toLowerCase(Locale.ROOT))
                .register(registry).increment());
    }

    /** The lease reaper expired a lease: the worker holding it died, hung, or was too slow. */
    public void leaseExpired(TaskKind kind, String taskQueue) {
        afterCommit(() -> Counter.builder("conductor.leases.expired")
                .description("Task leases that expired before the worker reported back")
                .tag("kind", label(kind))
                .tag("task_queue", taskQueue)
                .register(registry).increment());
    }

    /**
     * A task was leased to a worker. Records how long it had been ready ({@code leased_at - visible_at},
     * both database time): the schedule-to-start latency. Rising latency means workers can't keep up.
     */
    public void dispatched(TaskRow leased) {
        if (leased.visibleAt() == null || leased.leasedAt() == null) {
            return;
        }
        Duration waited = Duration.between(leased.visibleAt(), leased.leasedAt());
        afterCommit(() -> Timer.builder("conductor.tasks.schedule.to.start")
                .description("Time a ready task waited before a worker leased it")
                .tag("kind", label(leased.kind()))
                .tag("task_queue", leased.taskQueue())
                .publishPercentileHistogram()
                .maximumExpectedValue(Duration.ofMinutes(10))
                .register(registry)
                .record(waited.isNegative() ? Duration.ZERO : waited));
    }

    /** Times one transition, whether it commits or not: the work (and the lock it held) was done either way. */
    public <T> T timeTransition(Supplier<T> transition) {
        return transitions.record(transition);
    }

    static String label(TaskKind kind) {
        return kind.name().toLowerCase(Locale.ROOT);
    }

    private static void afterCommit(Runnable action) {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    action.run();
                }
            });
        } else {
            action.run();
        }
    }
}
