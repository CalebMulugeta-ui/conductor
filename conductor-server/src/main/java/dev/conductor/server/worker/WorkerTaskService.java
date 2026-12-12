package dev.conductor.server.worker;

import dev.conductor.core.Failure;
import dev.conductor.core.Payload;
import dev.conductor.core.RetryPolicy;
import dev.conductor.core.command.Command;
import dev.conductor.core.decide.WorkflowDecisions;
import dev.conductor.core.history.ActivityTaskCompleted;
import dev.conductor.core.history.ActivityTaskFailed;
import dev.conductor.core.history.ActivityTaskTimedOut;
import dev.conductor.core.history.HistoryEvent;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.TimeoutType;
import dev.conductor.core.history.WorkflowTaskStarted;
import dev.conductor.core.state.IllegalTransitionException;
import dev.conductor.core.state.WorkflowState;
import dev.conductor.server.config.ConductorProperties;
import dev.conductor.server.observability.ConductorMetrics;
import dev.conductor.server.observability.ConductorMetrics.AttemptOutcome;
import dev.conductor.server.observability.LogContext;
import dev.conductor.server.persistence.EventStore;
import dev.conductor.server.persistence.TaskRepository;
import dev.conductor.server.persistence.TaskRepository.ExpiredLease;
import dev.conductor.server.persistence.TaskRepository.OverdueTask;
import dev.conductor.server.persistence.TaskRow;
import dev.conductor.server.persistence.TaskRow.TaskKind;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.function.DoubleSupplier;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Everything workers (and the lease reaper) do to tasks: poll, heartbeat, complete, fail, time out.
 *
 * <p><b>Lock ordering.</b> Every operation that changes workflow history goes through
 * {@link EventStore#transition}, which locks the workflow's execution row; task rows are then locked
 * inside the decider. So the order is always workflow row, then task row, with one exception: polling a
 * workflow task must find the task first (SKIP LOCKED), then lock the workflow to record
 * WorkflowTaskStarted. That reverse order can't deadlock, because nothing that holds a workflow lock ever
 * waits on a PENDING workflow-task row: fenced operations only match LEASED rows, and new workflow tasks
 * are only inserted when none is open. The reaper deliberately scans without locks and re-checks each
 * row under the workflow lock, so it follows the normal order.
 */
@Service
public class WorkerTaskService {

    private static final Logger log = LoggerFactory.getLogger(WorkerTaskService.class);

    private final TaskRepository tasks;
    private final EventStore eventStore;
    private final TaskNotifier notifier;
    private final ConductorProperties properties;
    private final DoubleSupplier jitter;
    private final TransactionTemplate tx;
    private final ConductorMetrics metrics;

    public WorkerTaskService(TaskRepository tasks, EventStore eventStore, TaskNotifier notifier,
                             ConductorProperties properties, DoubleSupplier retryJitter, TransactionTemplate tx,
                             ConductorMetrics metrics) {
        this.tasks = tasks;
        this.eventStore = eventStore;
        this.notifier = notifier;
        this.properties = properties;
        this.jitter = retryJitter;
        this.tx = tx;
        this.metrics = metrics;
    }

    public record WorkflowTaskLease(TaskRow task, String workflowType, List<RecordedEvent> history) {
    }

    // =====================================================================================
    // Polling
    // =====================================================================================

    /** @param callerGone true once the polling worker has disconnected or given up; checked before each lease */
    public Optional<WorkflowTaskLease> pollWorkflowTask(String queue, String identity, Duration maxWait,
                                                        BooleanSupplier callerGone) {
        return longPoll(TaskKind.WORKFLOW, queue, maxWait, callerGone,
                () -> tx.execute(s -> tryLeaseWorkflowTask(queue, identity)));
    }

    public Optional<TaskRow> pollActivityTask(String queue, String identity, Duration maxWait,
                                              BooleanSupplier callerGone) {
        return longPoll(TaskKind.ACTIVITY, queue, maxWait, callerGone,
                () -> tx.execute(s -> tryLeaseActivityTask(queue, identity)));
    }

    /**
     * Try to lease; if nothing is available, wait for a wake-up signal or the re-check interval, then try
     * again, until maxWait runs out. Each attempt is its own short transaction: we never hold a DB
     * connection or a lock while waiting.
     *
     * <p>Before every attempt we check that the caller is still there. A worker that crashed mid-poll
     * leaves its poll waiting here; without the check, the next wake-up would lease a task to nobody and
     * the task would sit until its lease expired. (A cancel that lands after the lease commits can't be
     * prevented; the lease timeout covers that rare case.)
     */
    private <T> Optional<T> longPoll(TaskKind kind, String queue, Duration maxWait, BooleanSupplier callerGone,
                                     Supplier<Optional<T>> attempt) {
        long deadline = System.nanoTime() + maxWait.toNanos();
        while (true) {
            if (callerGone.getAsBoolean()) {
                notifier.notifyNow(kind, queue); // we may have consumed a wake-up meant for a task: pass it on
                return Optional.empty();
            }
            long version = notifier.version(kind, queue);
            Optional<T> result = attempt.get();
            if (result.isPresent()) {
                // Each wake-up rouses one waiting poll, and Postgres collapses identical NOTIFYs within a
                // transaction, so there can be more ready tasks than wake-ups. Hand the baton on: the next poll
                // looks, and if the queue is empty it just waits again. One extra query per task, instead of one
                // per idle poll.
                notifier.notifyNow(kind, queue);
                return result;
            }
            long remainingNanos = deadline - System.nanoTime();
            if (remainingNanos <= 0 || notifier.isShuttingDown()) {
                return Optional.empty();
            }
            Duration wait = Duration.ofNanos(Math.min(remainingNanos, properties.poll().recheckInterval().toNanos()));
            try {
                notifier.awaitChange(kind, queue, version, wait);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return Optional.empty();
            }
        }
    }

    private Optional<WorkflowTaskLease> tryLeaseWorkflowTask(String queue, String identity) {
        Optional<TaskRow> next = tasks.lockNextPending(TaskKind.WORKFLOW, queue);
        if (next.isEmpty()) {
            return Optional.empty();
        }
        TaskRow task = next.get();
        Duration timeout = properties.workflowTask().timeout();
        TaskRow leased = tasks.lease(task.taskId(), identity, timeout, timeout);
        metrics.dispatched(leased);

        boolean[] orphaned = {false};
        EventStore.TransitionResult result = eventStore.transition(task.workflowId(), state -> {
            boolean matches = state.workflowTask()
                    .map(wt -> wt.scheduledSeq() == task.scheduledEventSeq() && !wt.isStarted())
                    .orElse(false);
            if (!matches) {
                orphaned[0] = true;
                return List.of();
            }
            return List.of(new WorkflowTaskStarted(task.scheduledEventSeq(), identity));
        });
        if (orphaned[0]) {
            // Should be impossible (tasks and events are written together); retire the row rather than loop on it.
            log.warn("Retiring workflow task {} for {}: history has no matching scheduled task",
                    task.taskId(), task.workflowId());
            tasks.markCompleted(task.taskId());
            return Optional.empty();
        }
        return Optional.of(new WorkflowTaskLease(leased, result.state().workflowType(),
                eventStore.readHistory(task.workflowId())));
    }

    /** Activity leases don't touch history (no "started" event), so no workflow lock is needed here. */
    private Optional<TaskRow> tryLeaseActivityTask(String queue, String identity) {
        return tasks.lockNextPending(TaskKind.ACTIVITY, queue)
                .map(task -> tasks.lease(task.taskId(), identity,
                        task.options().initialLease(), task.options().startToCloseTimeout()))
                .map(leased -> {
                    metrics.dispatched(leased);
                    return leased;
                });
    }

    // =====================================================================================
    // Workflow task results
    // =====================================================================================

    public void completeWorkflowTask(TaskToken token, List<Command> commands) {
        try (LogContext ignored = taskLogContext(token)) {
            tx.executeWithoutResult(s -> {
                TaskRow task = requireTask(token, TaskKind.WORKFLOW);
                eventStore.transition(task.workflowId(), state -> {
                    fence(token);
                    List<HistoryEvent> events = WorkflowDecisions.completeWorkflowTask(state, commands);
                    tasks.markCompleted(token.taskId());
                    return events;
                });
            });
        } catch (IllegalArgumentException | IllegalTransitionException e) {
            // Bad commands (e.g. a reused activity seq) roll back the completion. Record the failure so the
            // problem is visible in history, then retry the task with backoff, instead of waiting for the
            // lease to time out.
            failWorkflowTask(token, new Failure("InvalidCommand", e.getMessage()));
            throw new InvalidCommandException(e.getMessage());
        }
    }

    public void failWorkflowTask(TaskToken token, Failure failure) {
        try (LogContext ignored = taskLogContext(token)) {
            tx.executeWithoutResult(s -> {
                TaskRow task = requireTask(token, TaskKind.WORKFLOW);
                eventStore.transition(task.workflowId(), state -> {
                    fence(token);
                    tasks.markCompleted(token.taskId());
                    return WorkflowDecisions.failWorkflowTask(state, failure);
                });
            });
        }
    }

    // =====================================================================================
    // Activity task results
    // =====================================================================================

    public void recordHeartbeat(TaskToken token, Payload details) {
        TaskRow task = requireTask(token, TaskKind.ACTIVITY);
        if (!tasks.heartbeat(token.taskId(), token.leaseToken(), details, task.options().heartbeatTimeout())) {
            throw new StaleLeaseException(token.taskId());
        }
    }

    public void completeActivityTask(TaskToken token, Payload result) {
        try (LogContext ignored = taskLogContext(token)) {
            completeActivityTaskInContext(token, result);
        }
    }

    private void completeActivityTaskInContext(TaskToken token, Payload result) {
        tx.executeWithoutResult(s -> {
            TaskRow task = requireTask(token, TaskKind.ACTIVITY);
            eventStore.transition(task.workflowId(), state -> {
                TaskRow leased = fence(token);
                tasks.markCompleted(leased.taskId());
                metrics.activityAttempt(leased.activityType(), AttemptOutcome.COMPLETED);
                if (state.isClosed()) {
                    return List.of(); // workflow finished without waiting for this activity; drop the result
                }
                return WorkflowDecisions.recordActivityOutcome(state,
                        new ActivityTaskCompleted(leased.scheduledEventSeq(), result, leased.attempt()));
            });
        });
    }

    /** @param nonRetryable the activity itself declared the error permanent (e.g. invalid input) */
    public void failActivityTask(TaskToken token, Failure failure, boolean nonRetryable) {
        try (LogContext ignored = taskLogContext(token)) {
            failActivityTaskInContext(token, failure, nonRetryable);
        }
    }

    private void failActivityTaskInContext(TaskToken token, Failure failure, boolean nonRetryable) {
        tx.executeWithoutResult(s -> {
            TaskRow task = requireTask(token, TaskKind.ACTIVITY);
            eventStore.transition(task.workflowId(), state -> {
                TaskRow leased = fence(token);
                metrics.activityAttempt(leased.activityType(), AttemptOutcome.FAILED);
                if (state.isClosed()) {
                    tasks.markCompleted(leased.taskId());
                    return List.of();
                }
                return retryOrFinish(state, leased, failure, nonRetryable,
                        () -> new ActivityTaskFailed(leased.scheduledEventSeq(), failure, leased.attempt()));
            });
        });
    }

    // =====================================================================================
    // Timeouts (called by LeaseReaper)
    // =====================================================================================

    /**
     * Handles one expired lease: the worker holding it is presumed dead (or too slow). Skips the task if its
     * workflow is locked right now (another node's reaper, or a transition in progress); a lease that is
     * still expired comes up again on the next pass. See {@link EventStore#tryTransition}.
     */
    public void timeOutExpiredLease(ExpiredLease expired) {
        try (LogContext ignored = LogContext.with(LogContext.TASK_ID, String.valueOf(expired.taskId()))) {
            timeOutExpiredLeaseInContext(expired);
        }
    }

    private void timeOutExpiredLeaseInContext(ExpiredLease expired) {
        tx.executeWithoutResult(s -> eventStore.tryTransition(expired.workflowId(), state -> {
            Optional<TaskRow> locked = tasks.lockLeased(expired.taskId(), expired.leaseToken());
            if (locked.isEmpty()) {
                return List.of(); // completed or re-leased since the scan; nothing to do
            }
            TaskRow task = locked.get();
            Instant now = tasks.dbNow();
            if (task.leaseExpiresAt().isAfter(now)) {
                return List.of(); // a heartbeat extended it since the scan
            }
            // The one engine event an operator most often needs to find: a worker died, hung or was too slow.
            log.info("Lease expired: {} task {} (attempt {}{}) was never reported back by its worker",
                    task.kind(), task.taskId(), task.attempt(),
                    task.activityType() == null ? "" : ", activity " + task.activityType());
            metrics.leaseExpired(task.kind(), task.taskQueue());
            if (task.kind() == TaskKind.ACTIVITY) {
                metrics.activityAttempt(task.activityType(), AttemptOutcome.TIMED_OUT);
            }

            if (task.kind() == TaskKind.WORKFLOW) {
                tasks.markCompleted(task.taskId());
                boolean ourTaskIsInFlight = state.workflowTask()
                        .map(wt -> wt.isStarted() && wt.scheduledSeq() == task.scheduledEventSeq())
                        .orElse(false);
                return ourTaskIsInFlight ? WorkflowDecisions.timeOutWorkflowTask(state) : List.of();
            }

            if (state.isClosed()) {
                tasks.markCompleted(task.taskId());
                return List.of();
            }
            TimeoutType type = classify(task, now);
            if (type == TimeoutType.SCHEDULE_TO_CLOSE) {
                tasks.markCompleted(task.taskId());
                return WorkflowDecisions.recordActivityOutcome(state,
                        new ActivityTaskTimedOut(task.scheduledEventSeq(), type));
            }
            return retryOrFinish(state, task, new Failure("TimeoutError", type + " timeout"), false,
                    () -> new ActivityTaskTimedOut(task.scheduledEventSeq(), type));
        }));
    }

    /** An activity nobody picked up before its schedule-to-close deadline (e.g. no workers running). Skips if locked. */
    public void timeOutOverduePendingTask(OverdueTask overdue) {
        tx.executeWithoutResult(s -> eventStore.tryTransition(overdue.workflowId(), state -> {
            Optional<TaskRow> locked = tasks.lockPending(overdue.taskId());
            if (locked.isEmpty() || locked.get().scheduleToCloseDeadline().isAfter(tasks.dbNow())) {
                return List.of();
            }
            TaskRow task = locked.get();
            tasks.markCompleted(task.taskId());
            if (state.isClosed()) {
                return List.of();
            }
            return WorkflowDecisions.recordActivityOutcome(state,
                    new ActivityTaskTimedOut(task.scheduledEventSeq(), TimeoutType.SCHEDULE_TO_CLOSE));
        }));
    }

    // =====================================================================================
    // Helpers
    // =====================================================================================

    /**
     * Retry the activity if its policy allows and the retry would start before the overall deadline;
     * otherwise record the final outcome. A retry writes no history event (SPEC §4.3).
     */
    private List<HistoryEvent> retryOrFinish(WorkflowState state, TaskRow task, Failure failure,
                                             boolean nonRetryable, Supplier<HistoryEvent> finalOutcome) {
        RetryPolicy policy = task.options().retryPolicy();
        if (!nonRetryable && policy.shouldRetry(task.attempt(), failure.type())) {
            Duration delay = policy.delayAfter(task.attempt(), jitter.getAsDouble());
            Instant deadline = task.scheduleToCloseDeadline();
            if (deadline == null || tasks.dbNow().plus(delay).isBefore(deadline)) {
                tasks.scheduleRetry(task.taskId(), delay, failure);
                return List.of();
            }
        }
        tasks.markCompleted(task.taskId());
        return WorkflowDecisions.recordActivityOutcome(state, finalOutcome.get());
    }

    private static TimeoutType classify(TaskRow task, Instant now) {
        if (task.scheduleToCloseDeadline() != null && !now.isBefore(task.scheduleToCloseDeadline())) {
            return TimeoutType.SCHEDULE_TO_CLOSE;
        }
        if (task.attemptDeadline() != null && !now.isBefore(task.attemptDeadline())) {
            return TimeoutType.START_TO_CLOSE;
        }
        return TimeoutType.HEARTBEAT;
    }

    private static LogContext taskLogContext(TaskToken token) {
        return LogContext.with(LogContext.TASK_ID, String.valueOf(token.taskId()));
    }

    private TaskRow requireTask(TaskToken token, TaskKind kind) {
        TaskRow task = tasks.find(token.taskId()).orElseThrow(() -> new TaskNotFoundException(token.taskId()));
        if (task.kind() != kind) {
            throw new TaskNotFoundException("task " + token.taskId() + " is not a " + kind + " task");
        }
        return task;
    }

    /** Locks the task row if (and only if) the caller still holds the lease. Must run under the workflow lock. */
    private TaskRow fence(TaskToken token) {
        return tasks.lockLeased(token.taskId(), token.leaseToken())
                .orElseThrow(() -> new StaleLeaseException(token.taskId()));
    }
}
