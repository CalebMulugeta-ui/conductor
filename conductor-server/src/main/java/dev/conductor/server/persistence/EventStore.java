package dev.conductor.server.persistence;

import dev.conductor.core.RetryPolicy;
import dev.conductor.core.history.ActivityTaskScheduled;
import dev.conductor.core.history.HistoryEvent;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.TimerCanceled;
import dev.conductor.core.history.TimerFired;
import dev.conductor.core.history.TimerStarted;
import dev.conductor.core.history.WorkflowExecutionCompleted;
import dev.conductor.core.history.WorkflowExecutionFailed;
import dev.conductor.core.history.WorkflowTaskScheduled;
import dev.conductor.core.state.WorkflowState;
import dev.conductor.server.config.ConductorProperties;
import dev.conductor.server.observability.ConductorMetrics;
import dev.conductor.server.observability.LogContext;
import dev.conductor.server.observability.WorkflowTracing;
import dev.conductor.server.outbox.OutboxRepository;
import dev.conductor.server.persistence.TaskRow.TaskKind;
import dev.conductor.server.worker.TaskNotifier;
import dev.conductor.server.workflow.WorkflowNotFoundException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.DoubleSupplier;
import java.util.function.Function;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * The append-only event log and the one primitive every workflow state change goes through.
 *
 * <p>{@link #transition} is "decide, then evolve" inside a single transaction:
 * <ol>
 *   <li>lock the workflow's execution row (serializes transitions per workflow),
 *   <li>replay history into {@link WorkflowState},
 *   <li>ask the decider which events should happen next,
 *   <li>validate each by applying it to state (an illegal event throws, so the transaction rolls back),
 *   <li>insert the events and their outbox rows, materialize the tasks they imply, and update the
 *       projection.
 * </ol>
 * Either all of that commits or none of it does. Later milestones (task completion, timers, signals)
 * are new deciders, not new persistence paths.
 */
@Repository
public class EventStore {

    private final JdbcClient jdbc;
    private final EventCodec codec;
    private final WorkflowExecutionRepository executions;
    private final TaskRepository tasks;
    private final TimerRepository timers;
    private final TaskNotifier notifier;
    private final OutboxRepository outbox;
    private final ConductorMetrics metrics;
    private final WorkflowTracing tracing;
    private final boolean notifyOtherNodes;
    private final RetryPolicy workflowTaskRetry;
    private final DoubleSupplier jitter;

    public EventStore(JdbcClient jdbc, EventCodec codec, WorkflowExecutionRepository executions,
                      TaskRepository tasks, TimerRepository timers, TaskNotifier notifier,
                      OutboxRepository outbox, ConductorMetrics metrics, WorkflowTracing tracing,
                      ConductorProperties properties, DoubleSupplier retryJitter) {
        this.jdbc = jdbc;
        this.codec = codec;
        this.executions = executions;
        this.tasks = tasks;
        this.timers = timers;
        this.notifier = notifier;
        this.outbox = outbox;
        this.metrics = metrics;
        this.tracing = tracing;
        this.notifyOtherNodes = properties.poll().listenNotify();
        ConductorProperties.WorkflowTask wt = properties.workflowTask();
        // Workflow tasks that keep failing (e.g. a bug in workflow code) back off instead of hot-looping.
        this.workflowTaskRetry = new RetryPolicy(wt.retryInitialInterval(), 2.0, wt.retryMaximumInterval(), 0, null);
        this.jitter = retryJitter;
    }

    public record TransitionResult(WorkflowState state, List<RecordedEvent> newEvents) {
    }

    @Transactional
    public TransitionResult transition(String workflowId, Function<WorkflowState, List<HistoryEvent>> decider) {
        Instant startedAt = Instant.now(); // span timestamp only (tracing uses each node's clock)
        try (LogContext ignored = LogContext.with(LogContext.WORKFLOW_ID, workflowId)) {
            return metrics.timeTransition(() -> {
                if (!executions.lockForUpdate(workflowId)) {
                    throw new WorkflowNotFoundException(workflowId);
                }
                return decideAndAppend(workflowId, decider, startedAt);
            });
        }
    }

    /**
     * {@link #transition}, unless another transaction already holds the workflow's lock: then it does
     * nothing and returns empty instead of waiting. For background scanners, where the item will come up
     * again on the next pass anyway. Skipping costs a skipped item one scan interval; waiting would make
     * every node queue behind the others on the same rows, replaying histories only to find the work done.
     * Same lock order as {@link #transition} (workflow row first), so this adds no deadlock risk.
     */
    @Transactional
    public Optional<TransitionResult> tryTransition(String workflowId,
                                                    Function<WorkflowState, List<HistoryEvent>> decider) {
        Instant startedAt = Instant.now();
        if (!executions.tryLockForUpdate(workflowId)) {
            return Optional.empty(); // skipped: not timed, nothing was done
        }
        try (LogContext ignored = LogContext.with(LogContext.WORKFLOW_ID, workflowId)) {
            return Optional.of(metrics.timeTransition(() -> decideAndAppend(workflowId, decider, startedAt)));
        }
    }

    /** With the workflow lock held: replay, decide, and append (inside a span, if anything is appended). */
    private TransitionResult decideAndAppend(String workflowId, Function<WorkflowState, List<HistoryEvent>> decider,
                                             Instant startedAt) {
        WorkflowState state = WorkflowState.replay(readHistory(workflowId));
        // Log lines from here on point at the workflow's trace, even before the transition's span exists.
        try (LogContext ignored = LogContext.with(LogContext.TRACE_ID, WorkflowTracing.traceId(state.traceContext()))) {
            List<HistoryEvent> events = decider.apply(state);
            List<RecordedEvent> appended = tracing.inTransitionSpan(workflowId, state.traceContext(), startedAt,
                    events, () -> append(workflowId, state, events));
            return new TransitionResult(state, appended);
        }
    }

    /**
     * Validates and appends events, mutating {@code state} to reflect them. The caller must already hold
     * the execution row lock (or have just inserted the row) in the current transaction.
     * {@code MANDATORY} makes calling this without a transaction an error instead of a silent
     * statement-by-statement auto-commit that could persist half a transition.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public List<RecordedEvent> append(String workflowId, WorkflowState state, List<HistoryEvent> events) {
        if (events.isEmpty()) {
            return List.of();
        }
        // Database time, not JVM time: with several engine nodes, their clocks disagree; the DB's doesn't.
        // now() is the transaction start time, so every event in one transition shares a timestamp.
        Instant now = jdbc.sql("SELECT now()").query(OffsetDateTime.class).single().toInstant();

        List<RecordedEvent> recorded = new ArrayList<>(events.size());
        for (HistoryEvent event : events) {
            RecordedEvent next = new RecordedEvent(state.lastSeq() + 1, now, event);
            state.apply(next); // throws IllegalTransitionException -> whole transaction rolls back
            recorded.add(next);
        }

        for (RecordedEvent event : recorded) {
            insertEvent(workflowId, event);
            // Same transaction as the event: it is published if and only if it committed (SPEC §4.4).
            // Unconditional on purpose: if this depended on node config, a node configured without the outbox
            // (e.g. an old pod mid-rollout) would commit events that are never published.
            outbox.insert(workflowId, event.seq());
            materialize(workflowId, state, event, now);
        }
        executions.updateProjection(workflowId, state, now);
        metrics.eventsAppended(state.workflowType(), recorded); // counted once this transaction commits
        return recorded;
    }

    @Transactional(readOnly = true)
    public List<RecordedEvent> readHistory(String workflowId) {
        return jdbc.sql("""
                        SELECT seq, event_type, attributes::text AS attributes, created_at
                        FROM workflow_events WHERE workflow_id = ? ORDER BY seq
                        """)
                .param(workflowId)
                .query((rs, n) -> new RecordedEvent(
                        rs.getLong("seq"),
                        SqlTime.instant(rs, "created_at"),
                        codec.fromJson(rs.getString("event_type"), rs.getString("attributes"))))
                .list();
    }

    private void insertEvent(String workflowId, RecordedEvent event) {
        jdbc.sql("""
                        INSERT INTO workflow_events (workflow_id, seq, event_type, attributes, created_at)
                        VALUES (:id, :seq, :type, CAST(:attributes AS jsonb), :createdAt)
                        """)
                .param("id", workflowId)
                .param("seq", event.seq())
                .param("type", event.event().eventType())
                .param("attributes", codec.toJson(event.event()))
                .param("createdAt", event.recordedAt().atOffset(ZoneOffset.UTC))
                .update();
    }

    /**
     * Wakes long-polls waiting for this queue once the transaction commits: on this node directly, and on
     * every other node through a Postgres NOTIFY (also delivered only on commit). This node hears its own
     * NOTIFY too; the extra wake-up costs one empty re-check.
     */
    private void wakePollers(TaskKind kind, String taskQueue) {
        notifier.notifyAfterCommit(kind, taskQueue);
        if (notifyOtherNodes) {
            tasks.notifyOtherNodes(kind, taskQueue);
        }
    }

    /**
     * Events that schedule work create the matching queue or timer row in the same transaction. This is why
     * the queue lives in Postgres: "event recorded" and "work enqueued" can never disagree (SPEC §4.2).
     * Leasing, completing and retrying existing task rows happens in WorkerTaskService, under the same lock.
     */
    private void materialize(String workflowId, WorkflowState state, RecordedEvent event, Instant now) {
        switch (event.event()) {
            case WorkflowTaskScheduled e -> {
                int failures = state.consecutiveWorkflowTaskFailures();
                Instant visibleAt = failures == 0
                        ? now
                        : now.plus(workflowTaskRetry.delayAfter(failures, jitter.getAsDouble()));
                tasks.insertWorkflowTask(workflowId, state.taskQueue(), event.seq(), visibleAt, state.traceContext());
                wakePollers(TaskKind.WORKFLOW, state.taskQueue());
            }
            case ActivityTaskScheduled e -> {
                tasks.insertActivityTask(workflowId, event.seq(), e, now, state.traceContext());
                wakePollers(TaskKind.ACTIVITY, e.taskQueue());
            }
            case TimerStarted e -> timers.insert(workflowId, e.timerSeq(), event.seq(), now.plus(e.duration()));
            case TimerFired e -> timers.markFired(workflowId, e.timerSeq());
            case TimerCanceled e -> timers.markCanceled(workflowId, e.timerSeq());
            case WorkflowExecutionCompleted e -> timers.cancelAllPending(workflowId);
            case WorkflowExecutionFailed e -> timers.cancelAllPending(workflowId);
            default -> {
                // Other events don't create or change rows.
            }
        }
    }
}
