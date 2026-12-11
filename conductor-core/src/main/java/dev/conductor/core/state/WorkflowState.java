package dev.conductor.core.state;

import dev.conductor.core.Failure;
import dev.conductor.core.Payload;
import dev.conductor.core.WorkflowStatus;
import dev.conductor.core.history.ActivityTaskCompleted;
import dev.conductor.core.history.ActivityTaskFailed;
import dev.conductor.core.history.ActivityTaskScheduled;
import dev.conductor.core.history.ActivityTaskTimedOut;
import dev.conductor.core.history.HistoryEvent;
import dev.conductor.core.history.RecordedEvent;
import dev.conductor.core.history.SignalReceived;
import dev.conductor.core.history.TimerCanceled;
import dev.conductor.core.history.TimerFired;
import dev.conductor.core.history.TimerStarted;
import dev.conductor.core.history.WorkflowExecutionCompleted;
import dev.conductor.core.history.WorkflowExecutionFailed;
import dev.conductor.core.history.WorkflowExecutionStarted;
import dev.conductor.core.history.WorkflowTaskCompleted;
import dev.conductor.core.history.WorkflowTaskFailed;
import dev.conductor.core.history.WorkflowTaskScheduled;
import dev.conductor.core.history.WorkflowTaskStarted;
import dev.conductor.core.history.WorkflowTaskTimedOut;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * The state of one workflow execution, derived by folding its history: {@code state = fold(apply, events)}.
 *
 * <p>This is the "evolve" half of event sourcing, and the single place that knows which transitions
 * are legal. The engine validates every new event by applying it here before appending it, so an
 * illegal event can never reach the database.
 *
 * <p>Design note: instances are mutable but confined. One is built per transaction from history, used
 * on one thread, then discarded. A purely immutable version would copy the activity map on every
 * event, making replay O(n²) for no real safety benefit here.
 */
public final class WorkflowState {

    private String workflowType;
    private String taskQueue;
    private Payload input;
    private Map<String, String> traceContext = Map.of();
    private WorkflowStatus status;
    private Payload result;
    private Failure failure;
    private long lastSeq;
    private WorkflowTaskState workflowTask;
    private final Map<Long, ScheduledActivity> openActivities = new LinkedHashMap<>();
    private final Set<Long> usedActivitySeqs = new HashSet<>();
    private final Map<Long, OpenTimer> openTimers = new LinkedHashMap<>();
    private final Set<Long> usedTimerSeqs = new HashSet<>();
    private final Set<String> signalRequestIds = new HashSet<>();
    /** True while we are inside the run of command events that follows a WorkflowTaskCompleted. */
    private boolean inCommandBatch;
    /** An outcome arrived while a workflow task was started, so that worker replayed stale history. */
    private boolean eventsUnseenByWorkflowTask;
    private int consecutiveWorkflowTaskFailures;

    private WorkflowState() {
    }

    public static WorkflowState empty() {
        return new WorkflowState();
    }

    public static WorkflowState replay(Iterable<RecordedEvent> history) {
        WorkflowState state = new WorkflowState();
        for (RecordedEvent event : history) {
            state.apply(event);
        }
        return state;
    }

    /**
     * Applies one event, or throws {@link IllegalTransitionException} and leaves state unchanged.
     * Every case validates fully before mutating anything.
     */
    public void apply(RecordedEvent recorded) {
        long expectedSeq = lastSeq + 1;
        if (recorded.seq() != expectedSeq) {
            throw illegal("expected seq " + expectedSeq + " but got " + recorded.seq());
        }
        HistoryEvent event = recorded.event();
        long seq = recorded.seq();

        if (!isStarted() && !(event instanceof WorkflowExecutionStarted)) {
            throw illegal("first event must be WorkflowExecutionStarted, got " + event.eventType());
        }
        if (isClosed()) {
            throw illegal("workflow is closed (" + status + "); cannot apply " + event.eventType());
        }
        if (event.isCommandEvent() && !inCommandBatch) {
            throw illegal("command event " + event.eventType()
                    + " must directly follow WorkflowTaskCompleted (seq " + seq + ")");
        }

        switch (event) {
            case WorkflowExecutionStarted e -> {
                if (isStarted()) {
                    throw illegal("workflow already started");
                }
                workflowType = e.workflowType();
                taskQueue = e.taskQueue();
                input = e.input();
                traceContext = e.traceContext();
                status = WorkflowStatus.RUNNING;
            }
            case WorkflowTaskScheduled e -> {
                if (workflowTask != null) {
                    throw illegal("a workflow task is already open (scheduled at seq "
                            + workflowTask.scheduledSeq() + ")");
                }
                workflowTask = new WorkflowTaskState(seq, null);
                eventsUnseenByWorkflowTask = false; // the next worker reads the whole history
            }
            case WorkflowTaskStarted e -> {
                if (workflowTask != null && workflowTask.isStarted()) {
                    throw illegal("workflow task scheduled at seq " + workflowTask.scheduledSeq()
                            + " is already started");
                }
                if (workflowTask == null || workflowTask.scheduledSeq() != e.scheduledSeq()) {
                    throw illegal("no scheduled workflow task at seq " + e.scheduledSeq());
                }
                workflowTask = new WorkflowTaskState(e.scheduledSeq(), seq);
            }
            case WorkflowTaskCompleted e -> {
                requireStartedWorkflowTask(e.scheduledSeq(), e.startedSeq());
                workflowTask = null;
                consecutiveWorkflowTaskFailures = 0;
            }
            case WorkflowTaskFailed e -> {
                requireStartedWorkflowTask(e.scheduledSeq(), e.startedSeq());
                workflowTask = null;
                consecutiveWorkflowTaskFailures++;
            }
            case WorkflowTaskTimedOut e -> {
                requireStartedWorkflowTask(e.scheduledSeq(), e.startedSeq());
                workflowTask = null;
                consecutiveWorkflowTaskFailures++;
            }
            case ActivityTaskScheduled e -> {
                if (usedActivitySeqs.contains(e.activitySeq())) {
                    throw illegal("activitySeq " + e.activitySeq() + " was already scheduled");
                }
                usedActivitySeqs.add(e.activitySeq());
                openActivities.put(seq, new ScheduledActivity(
                        seq, e.activitySeq(), e.activityType(), e.taskQueue(), e.input()));
            }
            case ActivityTaskCompleted e -> closeActivity(e.scheduledSeq());
            case ActivityTaskFailed e -> closeActivity(e.scheduledSeq());
            case ActivityTaskTimedOut e -> closeActivity(e.scheduledSeq());
            case TimerStarted e -> {
                if (usedTimerSeqs.contains(e.timerSeq())) {
                    throw illegal("timerSeq " + e.timerSeq() + " was already started");
                }
                usedTimerSeqs.add(e.timerSeq());
                openTimers.put(e.timerSeq(), new OpenTimer(e.timerSeq(), seq, e.duration()));
            }
            case TimerFired e -> {
                closeTimer(e.timerSeq());
                markUnseenIfWorkflowTaskStarted();
            }
            case TimerCanceled e -> closeTimer(e.timerSeq());
            case SignalReceived e -> {
                if (e.requestId() != null && signalRequestIds.contains(e.requestId())) {
                    throw illegal("signal with requestId " + e.requestId() + " was already recorded");
                }
                if (e.requestId() != null) {
                    signalRequestIds.add(e.requestId());
                }
                markUnseenIfWorkflowTaskStarted();
            }
            case WorkflowExecutionCompleted e -> {
                status = WorkflowStatus.COMPLETED;
                result = e.result();
            }
            case WorkflowExecutionFailed e -> {
                status = WorkflowStatus.FAILED;
                failure = e.failure();
            }
        }

        inCommandBatch = event instanceof WorkflowTaskCompleted || event.isCommandEvent();
        lastSeq = seq;
    }

    private void requireStartedWorkflowTask(long scheduledSeq, long startedSeq) {
        boolean matches = workflowTask != null
                && workflowTask.isStarted()
                && workflowTask.scheduledSeq() == scheduledSeq
                && workflowTask.startedSeq() == startedSeq;
        if (!matches) {
            throw illegal("no started workflow task matching scheduledSeq=" + scheduledSeq
                    + " startedSeq=" + startedSeq);
        }
    }

    private void closeActivity(long scheduledSeq) {
        if (openActivities.remove(scheduledSeq) == null) {
            throw illegal("no open activity scheduled at seq " + scheduledSeq);
        }
        markUnseenIfWorkflowTaskStarted();
    }

    private void closeTimer(long timerSeq) {
        if (openTimers.remove(timerSeq) == null) {
            throw illegal("no open timer " + timerSeq);
        }
    }

    /** Something the workflow must react to arrived after the in-flight worker read its history. */
    private void markUnseenIfWorkflowTaskStarted() {
        if (workflowTask != null && workflowTask.isStarted()) {
            eventsUnseenByWorkflowTask = true;
        }
    }

    private IllegalTransitionException illegal(String message) {
        return new IllegalTransitionException(message);
    }

    public boolean isStarted() {
        return status != null;
    }

    public boolean isClosed() {
        return status != null && status.isTerminal();
    }

    public String workflowType() {
        return workflowType;
    }

    public String taskQueue() {
        return taskQueue;
    }

    /** The trace context recorded at start (see {@link WorkflowExecutionStarted}); empty if none. */
    public Map<String, String> traceContext() {
        return traceContext;
    }

    public Payload input() {
        return input;
    }

    /** Null until the workflow has started. */
    public WorkflowStatus status() {
        return status;
    }

    public Payload result() {
        return result;
    }

    public Failure failure() {
        return failure;
    }

    /** Seq of the last applied event; 0 for an empty history. The next event must be {@code lastSeq + 1}. */
    public long lastSeq() {
        return lastSeq;
    }

    public Optional<WorkflowTaskState> workflowTask() {
        return Optional.ofNullable(workflowTask);
    }

    /**
     * True if an activity outcome was recorded while the current workflow task was already started. That
     * worker is replaying a history that doesn't include it, so a follow-up workflow task is needed after
     * it completes (SPEC §6.2).
     */
    public boolean hasEventsUnseenByWorkflowTask() {
        return eventsUnseenByWorkflowTask;
    }

    /** Workflow-task failures/timeouts since the last successful completion; drives retry backoff. */
    public int consecutiveWorkflowTaskFailures() {
        return consecutiveWorkflowTaskFailures;
    }

    /** Open activities keyed by the seq of their ActivityTaskScheduled event, in scheduling order. */
    public Map<Long, ScheduledActivity> openActivities() {
        return Collections.unmodifiableMap(openActivities);
    }

    /** Timers that have started and neither fired nor been canceled, keyed by timerSeq. */
    public Map<Long, OpenTimer> openTimers() {
        return Collections.unmodifiableMap(openTimers);
    }

    /** True if a timer with this seq was ever started (whether or not it is still open). */
    public boolean timerWasStarted(long timerSeq) {
        return usedTimerSeqs.contains(timerSeq);
    }

    /** True if a signal with this client request id is already in history (dedup of retried signals). */
    public boolean hasSignalRequestId(String requestId) {
        return signalRequestIds.contains(requestId);
    }
}
